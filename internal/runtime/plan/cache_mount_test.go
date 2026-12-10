package plan

import (
	"strings"
	"testing"
)

// TestCacheMountValidate pins the fail-closed contract for one cache mount: a
// mount renders into a Dockerfile RUN flag, so an id or target that could
// terminate the flag or mount an unintended path, or an unknown sharing mode,
// is rejected with an explicit error while every legal form passes.
func TestCacheMountValidate(t *testing.T) {
	tests := []struct {
		name    string
		mount   CacheMount
		wantErr string
	}{
		{
			name: "shared uv cache is valid",
			mount: CacheMount{
				ID:      "relay-uv-0.12.17-python3.14-glibc-deps",
				Target:  "/root/.cache/uv",
				Sharing: "shared",
			},
		},
		{
			name: "locked store with dots and dashes is valid",
			mount: CacheMount{
				ID:      "relay-pnpm-12.10.1-nodejs24.x-musl-deps",
				Target:  "/tmp/relay-pnpm-store",
				Sharing: "locked",
			},
		},
		{
			name: "private sharing is valid",
			mount: CacheMount{
				ID: "relay-x-deps", Target: "/root/.cache/uv", Sharing: "private",
			},
		},
		{
			name:    "empty id",
			mount:   CacheMount{ID: "", Target: "/root/.cache/uv", Sharing: "shared"},
			wantErr: "cache mount id is empty",
		},
		{
			name:    "id that could split the RUN flag options",
			mount:   CacheMount{ID: "relay x,target=/evil", Target: "/root/.cache/uv", Sharing: "shared"},
			wantErr: "unsafe character",
		},
		{
			name:    "empty target",
			mount:   CacheMount{ID: "relay-x-deps", Target: "", Sharing: "shared"},
			wantErr: "cache mount target is empty",
		},
		{
			name:    "relative target",
			mount:   CacheMount{ID: "relay-x-deps", Target: "root/.cache/uv", Sharing: "shared"},
			wantErr: "must be an absolute clean path",
		},
		{
			name:    "unclean target",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/../uv", Sharing: "shared"},
			wantErr: "must be an absolute clean path",
		},
		{
			name:    "container root target",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/", Sharing: "shared"},
			wantErr: "must not be the container root",
		},
		{
			name:    "target with a space",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/uv cache", Sharing: "shared"},
			wantErr: "unsafe characters",
		},
		{
			name:    "target with a comma",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/uv,evil", Sharing: "shared"},
			wantErr: "unsafe characters",
		},
		{
			name:    "target with a newline",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/uv\n", Sharing: "shared"},
			wantErr: "control characters",
		},
		{
			name:    "target with a control character",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/uv\x07", Sharing: "shared"},
			wantErr: "control characters",
		},
		{
			name:    "unknown sharing mode",
			mount:   CacheMount{ID: "relay-x-deps", Target: "/root/.cache/uv", Sharing: "sometimes"},
			wantErr: "must be shared, private, or locked",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.mount.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want an error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// TestValidateCacheMountID pins the id charset: letters, digits, dot,
// underscore, and dash survive into the RUN flag verbatim; anything that could
// terminate the flag or its comma-separated options is rejected, and the empty
// id never silently renders an unscoped mount.
func TestValidateCacheMountID(t *testing.T) {
	valid := []string{
		"a",
		"relay-uv-0.12.17-python3.14-glibc-deps",
		"relay.pnpm_12.nodejs24.x-musl-install-arm64",
	}
	for _, id := range valid {
		if err := ValidateCacheMountID(id); err != nil {
			t.Errorf("ValidateCacheMountID(%q) = %v, want nil", id, err)
		}
	}
	invalid := []string{
		"",
		"relay deps",
		"relay,deps",
		"relay=deps",
		"relay/deps",
		"relay\ndeps",
	}
	for _, id := range invalid {
		err := ValidateCacheMountID(id)
		if err == nil {
			t.Errorf("ValidateCacheMountID(%q) = nil, want an error", id)
		}
	}
}

// TestSpecCacheIDBase pins the app-independent id base: it is derived from the
// runtime's cache compatibility identity so a changed runtime, package manager,
// version, or libc never reuses an incompatible cache, falling back to the
// runtime name (then a fixed token) when the compatibility identity is absent,
// and it is deterministic per role.
func TestSpecCacheIDBase(t *testing.T) {
	tests := []struct {
		name string
		spec Spec
		role string
		want string
	}{
		{
			name: "compatibility identity",
			spec: Spec{
				Name:               "python3.14",
				CacheCompatibility: "uv-0.12.17-python3.14-glibc",
			},
			role: "deps",
			want: "relay-uv-0.12.17-python3.14-glibc-deps",
		},
		{
			name: "falls back to the runtime name",
			spec: Spec{Name: "python3.14"},
			role: "install",
			want: "relay-python3.14-install",
		},
		{
			name: "falls back to a fixed token",
			spec: Spec{},
			role: "deps",
			want: "relay-runtime-deps",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.spec.CacheIDBase(tc.role)
			if got != tc.want {
				t.Errorf("CacheIDBase(%q) = %q, want %q", tc.role, got, tc.want)
			}
			if again := tc.spec.CacheIDBase(tc.role); again != got {
				t.Errorf("CacheIDBase not deterministic: %q then %q", got, again)
			}
		})
	}

	// Roles on one spec share the compatibility identity but never each other's
	// id, so a dependency cache and a managed-install cache stay distinct.
	spec := Spec{Name: "nodejs24.x", CacheCompatibility: "pnpm-12.10.1-nodejs24.x-musl"}
	deps, install := spec.CacheIDBase("deps"), spec.CacheIDBase("install")
	if deps == install {
		t.Errorf("deps and install roles share the id %q; they must be distinct", deps)
	}
	other := spec
	other.CacheCompatibility = "pnpm-13.0.0-nodejs24.x-musl"
	if other.CacheIDBase("deps") == deps {
		t.Error("a changed package-manager version must change the cache id base")
	}
}
