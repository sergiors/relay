//go:build !integration && !e2e

package runtime

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/moby/moby/client"
)

// scriptedDocker is an in-memory Docker Engine API used by unit tests that read
// daemon state but need no real daemon (image listing, container listing). It
// routes requests by method + path substring to a canned JSON body so the
// production client call path (URL building, response decoding) is exercised
// without httptest or a socket. Unmatched requests fail the test rather than
// silently returning an empty list.
type scriptedDocker struct {
	t      *testing.T
	routes []dockerRoute
}

type dockerRoute struct {
	method string // http.MethodGet / http.MethodHead; empty matches any
	path   string // path substring; empty matches any
	body   string
	status int // 0 means 200
	// onMatch, when set, runs once when the route matches. It lets a test count
	// or record calls (e.g. how many pulls were attempted) through the real
	// client call path.
	onMatch func()
	// onBody, when set, runs once when the route matches with the FULL request
	// body already read. It lets a test inspect the JSON a client call sends
	// (e.g. a container create's Config.Env) through the real client path.
	onBody func(body []byte)
	// onRequest, when set, runs once when the route matches with the *http.Request
	// in hand. It lets a test observe the request's context (in particular the
	// deadline/cancellation of a Docker API call) through the real client path,
	// without a real daemon.
	onRequest func(req *http.Request)
	// fail, when set, is evaluated after onRequest and, if it returns a non-nil
	// error, is returned by RoundTrip instead of a response. It lets a test
	// simulate a transport-level failure (e.g. a request whose context was
	// cancelled) through the real client call path.
	fail func(req *http.Request) error
	// serve, when set, REPLACES the route's static status/body with a per-request
	// response. It lets a test model dynamic daemon state — e.g. an image that
	// does not exist until a build completes — through the real client call path.
	// Returning (0, "") falls back to the static status/body.
	serve func(req *http.Request) (status int, body string)
}

func (s *scriptedDocker) RoundTrip(r *http.Request) (*http.Response, error) {
	for _, rt := range s.routes {
		if rt.method != "" && rt.method != r.Method {
			continue
		}
		if rt.path != "" && !strings.Contains(r.URL.Path, rt.path) {
			continue
		}
		if rt.onMatch != nil {
			rt.onMatch()
		}
		if rt.onRequest != nil {
			rt.onRequest(r)
		}
		if rt.fail != nil {
			if err := rt.fail(r); err != nil {
				return nil, err
			}
		}
		// Always consume the request body, exactly as a real HTTP transport does
		// before returning the response: the production build path streams the
		// context tar through the request body, so a transport that never reads it
		// would leave the producer blocked (and mask a leak). onBody observes the
		// fully-read bytes when the test asked for them.
		var reqBody []byte
		if r.Body != nil {
			reqBody, _ = io.ReadAll(r.Body)
		}
		if rt.onBody != nil {
			rt.onBody(reqBody)
		}
		status := rt.status
		body := rt.body
		if rt.serve != nil {
			// A dynamic route answers per request; a (0, "") answer falls back
			// to the static status/body above.
			serveStatus, serveBody := rt.serve(r)
			if serveStatus != 0 || serveBody != "" {
				status, body = serveStatus, serveBody
			}
		}
		if status == 0 {
			status = http.StatusOK
		}
		if body == "" {
			body = "{}"
		}
		return &http.Response{
			StatusCode: status,
			Body:       io.NopCloser(strings.NewReader(body)),
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Request:    r,
		}, nil
	}
	// Fail loudly: an unscripted daemon call means the test's routing is wrong.
	s.t.Errorf("scriptedDocker: unhandled request %s %s", r.Method, r.URL.Path)
	return &http.Response{
		StatusCode: http.StatusNotFound,
		Body:       io.NopCloser(strings.NewReader(`{"message":"not found"}`)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Request:    r,
	}, nil
}

// newScriptedDockerClient returns a client wired to the scripted routes. The
// ping route every Relay client issues first is always provided. So is a
// default ImageSave answer: every create path streams the image archive to
// validate Relay's baseline /tmp target against the immutable image content,
// so a test whose subject is not image validation receives an archive where
// every Relay-mounted writable path (/tmp, /run, /var/cache) is an ordinary
// directory. Routes are matched in order, so an explicit /images/get route
// passed by a test overrides this default.
func newScriptedDockerClient(t *testing.T, routes ...dockerRoute) *client.Client {
	t.Helper()
	s := &scriptedDocker{t: t, routes: append(append([]dockerRoute{
		{method: http.MethodHead, path: "/_ping", body: ""},
		{method: http.MethodGet, path: "/_ping", body: "OK"},
	}, routes...), dockerRoute{
		method: http.MethodGet, path: "/images/get",
		body: safeWritableTargetsArchive(t),
	})}
	cli, err := client.New(client.WithHTTPClient(&http.Client{Transport: s}))
	if err != nil {
		t.Fatalf("scripted docker client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// imageListJSON renders a minimal /images/json response for the given repo tag
// sets, mirroring the fields relayTags reads. It emits images with NO labels (a
// pre-labels/foreign image shape); use labeledImageListJSON for managed images.
func imageListJSON(tags ...string) string {
	var items []string
	for _, tag := range tags {
		items = append(items, fmt.Sprintf(`{"RepoTags":[%q],"Id":"sha256:%s"}`, tag, strings.Repeat("0", 4)))
	}
	return "[" + strings.Join(items, ",") + "]"
}

// scriptedImage is one image in a scripted /images/json response, with an
// optional full label set so tests can exercise the strict managed-image
// classification (relay.type=app + a matching relay.app).
type scriptedImage struct {
	tags   []string
	labels map[string]string
}

// labeledImageListJSON renders a scripted image list honoring each image's
// labels. Images with no labels render with no "Labels" field, matching the
// daemon's shape for an unlabeled image.
func labeledImageListJSON(images ...scriptedImage) string {
	var items []string
	for _, img := range images {
		tags := make([]string, 0, len(img.tags))
		for _, t := range img.tags {
			tags = append(tags, strconv.Quote(t))
		}
		item := fmt.Sprintf(`{"RepoTags":[%s],"Id":"sha256:%s"`, strings.Join(tags, ","), strings.Repeat("0", 4))
		if len(img.labels) > 0 {
			labels, err := json.Marshal(img.labels)
			if err != nil {
				panic(err) // static test construction; a map[string]string cannot fail
			}
			item += `,"Labels":` + string(labels)
		}
		items = append(items, item+"}")
	}
	return "[" + strings.Join(items, ",") + "]"
}
