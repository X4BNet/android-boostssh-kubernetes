package kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestLivePrivateOCIAuthenticationAndMissingTag(t *testing.T) {
	s := fixtureSession(t)
	chart, err := base64.StdEncoding.DecodeString(fixtureChart(t))
	if err != nil {
		t.Fatal(err)
	}
	config := []byte(`{"name":"fixture","version":"0.1.0","apiVersion":"v2"}`)
	digest := func(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }
	descriptor := func(media string, b []byte) map[string]any {
		return map[string]any{"mediaType": media, "digest": digest(b), "size": len(b)}
	}
	manifest, _ := json.Marshal(map[string]any{"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json", "config": descriptor("application/vnd.cncf.helm.config.v1+json", config), "layers": []any{descriptor("application/vnd.cncf.helm.chart.content.v1.tar+gzip", chart)}})
	var authorized atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "fixture" || password != "fixture-private-password" {
			w.Header().Set("WWW-Authenticate", `Basic realm="fixture"`)
			w.WriteHeader(401)
			return
		}
		authorized.Add(1)
		var body []byte
		media := "application/octet-stream"
		switch r.URL.Path {
		case "/v2/":
			body = []byte(`{}`)
		case "/v2/review/fixture/manifests/0.1.0", "/v2/review/fixture/manifests/" + digest(manifest):
			body = manifest
			media = "application/vnd.oci.image.manifest.v1+json"
		case "/v2/review/fixture/blobs/" + digest(config):
			body = config
		case "/v2/review/fixture/blobs/" + digest(chart):
			body = chart
		default:
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Content-Type", media)
		w.Header().Set("Docker-Content-Digest", digest(body))
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		if r.Method != "HEAD" {
			w.Write(body)
		}
	}))
	defer server.Close()
	// Trust only the disposable registry connection in this non-parallel test.
	old := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	defer func() { http.DefaultTransport = old }()
	for _, tc := range []struct {
		name, password, version string
		failed                  bool
	}{{"wrong", "wrong", "0.1.0", true}, {"authorized", "fixture-private-password", "0.1.0", false}, {"missing", "fixture-private-password", "9.9.9", true}} {
		t.Run(tc.name, func(t *testing.T) {
			args, _ := json.Marshal(map[string]any{"action": "install", "namespace": "boostssh-review", "name": "private-preview", "chart": "oci://" + strings.TrimPrefix(server.URL, "https://") + "/review/fixture", "version": tc.version, "username": "fixture", "password": tc.password, "cacheDirectory": t.TempDir(), "dryRun": true})
			value, err := s.helm(context.Background(), args)
			if (err != nil) != tc.failed {
				t.Fatalf("Unexpected private OCI result: %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "fixture-private-password") {
				t.Fatal("Registry password leaked")
			}
			if !tc.failed {
				raw, _ := json.Marshal(value)
				if !strings.Contains(string(raw), "ConfigMap") {
					t.Fatal("Private chart not rendered")
				}
			}
		})
	}
	if authorized.Load() < 3 {
		t.Fatal("Authenticated manifest and blobs were not fetched")
	}
}
