//go:build !integration && !e2e

package runtime

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// tarFixtureEntry is one build-context entry a tar metadata test creates. A
// directory entry is declared before any file beneath it so its mode is part of
// the fixture rather than the host umask.
type tarFixtureEntry struct {
	rel     string
	dir     bool
	content string
	mode    os.FileMode
	modTime time.Time
}

func writeContextTarFixture(t *testing.T, root string, entries []tarFixtureEntry) {
	t.Helper()
	for _, e := range entries {
		target := filepath.Join(root, filepath.FromSlash(e.rel))
		if e.dir {
			if err := os.MkdirAll(target, e.mode); err != nil {
				t.Fatalf("mkdir %s: %v", e.rel, err)
			}
		} else {
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatalf("mkdir parent of %s: %v", e.rel, err)
			}
			if err := os.WriteFile(target, []byte(e.content), e.mode); err != nil {
				t.Fatalf("write %s: %v", e.rel, err)
			}
		}
		if err := os.Chmod(target, e.mode); err != nil {
			t.Fatalf("chmod %s: %v", e.rel, err)
		}
		if err := os.Chtimes(target, e.modTime, e.modTime); err != nil {
			t.Fatalf("chtimes %s: %v", e.rel, err)
		}
	}
}

func contextTarBytes(t *testing.T, root string) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := writeContextTar(context.Background(), root, &buf); err != nil {
		t.Fatalf("writeContextTar: %v", err)
	}
	return buf.Bytes()
}

// TestWriteContextTarNormalizesMetadataAndPreservesContent reads the actual
// writeContextTar output and pins both halves of its contract: the writer
// normalizes metadata that must not depend on the host (epoch mtime, root
// ownership, no user/group names, no PAX extensions), while preserving the
// entry's context path, directory marker, mode, size, and bytes.
func TestWriteContextTarNormalizesMetadataAndPreservesContent(t *testing.T) {
	root := t.TempDir()
	stamp := time.Date(2001, time.February, 3, 4, 5, 6, 0, time.UTC)
	entries := []tarFixtureEntry{
		{rel: "src", dir: true, mode: 0o755, modTime: stamp},
		{rel: "src/run.sh", content: "#!/bin/sh\necho hi\n", mode: 0o750, modTime: stamp.Add(time.Hour)},
		{rel: "src/nested", dir: true, mode: 0o700, modTime: stamp.Add(2 * time.Hour)},
		{rel: "src/nested/data.json", content: `{"n":1}`, mode: 0o640, modTime: stamp.Add(3 * time.Hour)},
	}
	writeContextTarFixture(t, root, entries)

	headers := map[string]tar.Header{}
	contents := map[string]string{}
	tr := tar.NewReader(bytes.NewReader(contextTarBytes(t, root)))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read %s: %v", hdr.Name, err)
		}
		headers[hdr.Name] = *hdr
		contents[hdr.Name] = string(body)
	}

	if len(headers) != len(entries) {
		t.Fatalf("tar entries = %d, want %d: %v", len(headers), len(entries), headers)
	}

	assertNormalizedTarHeader(t, headers["src/"], tar.TypeDir, 0o755, 0)
	assertNormalizedTarHeader(t, headers["src/run.sh"], tar.TypeReg, 0o750, int64(len(entries[1].content)))
	assertNormalizedTarHeader(t, headers["src/nested/"], tar.TypeDir, 0o700, 0)
	assertNormalizedTarHeader(t, headers["src/nested/data.json"], tar.TypeReg, 0o640, int64(len(entries[3].content)))

	if got := contents["src/run.sh"]; got != entries[1].content {
		t.Errorf("src/run.sh content = %q, want %q", got, entries[1].content)
	}
	if got := contents["src/nested/data.json"]; got != entries[3].content {
		t.Errorf("src/nested/data.json content = %q, want %q", got, entries[3].content)
	}
}

func assertNormalizedTarHeader(t *testing.T, hdr tar.Header, wantType byte, wantMode int64, wantSize int64) {
	t.Helper()
	if hdr.Typeflag != wantType {
		t.Errorf("%s Typeflag = %q, want %q", hdr.Name, hdr.Typeflag, wantType)
	}
	if hdr.Mode != wantMode {
		t.Errorf("%s Mode = %o, want %o", hdr.Name, hdr.Mode, wantMode)
	}
	if hdr.Size != wantSize {
		t.Errorf("%s Size = %d, want %d", hdr.Name, hdr.Size, wantSize)
	}
	if hdr.Uid != 0 || hdr.Gid != 0 {
		t.Errorf("%s ownership = %d:%d, want 0:0", hdr.Name, hdr.Uid, hdr.Gid)
	}
	if hdr.Uname != "" || hdr.Gname != "" {
		t.Errorf("%s names = %q:%q, want empty", hdr.Name, hdr.Uname, hdr.Gname)
	}
	if !hdr.ModTime.Equal(time.Unix(0, 0)) {
		t.Errorf("%s ModTime = %v, want epoch", hdr.Name, hdr.ModTime)
	}
	if !hdr.AccessTime.IsZero() || !hdr.ChangeTime.IsZero() {
		t.Errorf("%s access/change times = %v/%v, want zero", hdr.Name, hdr.AccessTime, hdr.ChangeTime)
	}
	if len(hdr.PAXRecords) != 0 {
		t.Errorf("%s PAX records = %v, want none", hdr.Name, hdr.PAXRecords)
	}
	if hdr.Format != tar.FormatUSTAR {
		t.Errorf("%s Format = %v, want USTAR", hdr.Name, hdr.Format)
	}
}

// TestWriteContextTarIsDeterministicAcrossSourceMetadata proves the tar bytes
// identify only normalized path, mode, and content, not the host's source
// metadata or creation order. Two contexts with the same relative tree but
// different file and directory timestamps, and created in opposite order, must
// produce byte-identical tars.
func TestWriteContextTarIsDeterministicAcrossSourceMetadata(t *testing.T) {
	firstStamp := time.Date(2001, time.February, 3, 4, 5, 6, 0, time.UTC)
	secondStamp := time.Date(2015, time.November, 27, 8, 9, 10, 0, time.UTC)

	first := []tarFixtureEntry{
		{rel: "app", dir: true, mode: 0o755, modTime: firstStamp},
		{rel: "app/index.js", content: "export const value = 1;\n", mode: 0o644, modTime: firstStamp.Add(time.Minute)},
		{rel: "app/nested", dir: true, mode: 0o755, modTime: firstStamp.Add(2 * time.Minute)},
		{rel: "app/nested/tool.sh", content: "#!/bin/sh\nexit 0\n", mode: 0o755, modTime: firstStamp.Add(3 * time.Minute)},
	}
	second := []tarFixtureEntry{
		{rel: "app/nested/tool.sh", content: "#!/bin/sh\nexit 0\n", mode: 0o755, modTime: secondStamp.Add(3 * time.Minute)},
		{rel: "app/nested", dir: true, mode: 0o755, modTime: secondStamp.Add(2 * time.Minute)},
		{rel: "app/index.js", content: "export const value = 1;\n", mode: 0o644, modTime: secondStamp.Add(time.Minute)},
		{rel: "app", dir: true, mode: 0o755, modTime: secondStamp},
	}

	firstRoot, secondRoot := t.TempDir(), t.TempDir()
	writeContextTarFixture(t, firstRoot, first)
	writeContextTarFixture(t, secondRoot, second)

	firstTar := contextTarBytes(t, firstRoot)
	secondTar := contextTarBytes(t, secondRoot)
	if !bytes.Equal(firstTar, secondTar) {
		t.Fatalf("tar bytes depend on source metadata or creation order:\nfirst %d bytes\nsecond %d bytes",
			len(firstTar), len(secondTar))
	}
}
