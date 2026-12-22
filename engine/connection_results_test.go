package kubernetes

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConnectionResultsKeepVersionIdentityAndPermissionDistinct(t *testing.T) {
	for _, tc := range []struct {
		name, namespace, version, username        string
		allowed                                   bool
		wantVersion, wantIdentity, wantPermission string
	}{
		{"allowed", "store", `{"gitVersion":"v1.32.1"}`, "fixture", true,
			"v1.32.1", "Authenticated as fixture", "Can list pods in store"},
		{"anonymous", "", `{"gitVersion":"v1.33.0"}`, "system:anonymous", false,
			"v1.33.0", "Anonymous:", "Cannot list pods in default. Fixture denied"},
		{"incomplete", "default", `{}`, "", false,
			"Version unavailable", "Unable to verify identity", "Cannot list pods in default."},
		{"blank values", "store", `{"gitVersion":"   "}`, "  ", true,
			"Version unavailable", "Unable to verify identity", "Can list pods in store"},
		{"unexpected version response", "store", "not JSON", "fixture", true,
			"Version unavailable", "Authenticated as fixture", "Can list pods in store"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/version":
					io.WriteString(w, tc.version)
				case "/apis/authentication.k8s.io/v1/selfsubjectreviews":
					json.NewEncoder(w).Encode(map[string]any{
						"apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview",
						"status": map[string]any{"userInfo": map[string]string{"username": tc.username}},
					})
				case "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
					json.NewEncoder(w).Encode(map[string]any{
						"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview",
						"status": map[string]any{"allowed": tc.allowed, "reason": "Fixture denied"},
					})
				default:
					t.Errorf("unexpected fixture request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			args, _ := json.Marshal(map[string]string{"namespace": tc.namespace})
			raw, err := sessionFor(t, server, nil).Call("connection-results", "test", args)
			if err != nil {
				t.Fatal(err)
			}
			var results map[string]string
			if err := json.Unmarshal(raw, &results); err != nil {
				t.Fatal(err)
			}
			for stage, want := range map[string]string{
				"network": "Connected", "tls": "Verified", "version": tc.wantVersion,
				"authentication": tc.wantIdentity, "authorization": tc.wantPermission,
			} {
				if !strings.HasPrefix(results[stage], want) {
					t.Errorf("%s = %q, want prefix %q", stage, results[stage], want)
				}
			}
		})
	}
}

func TestResourcePickerOrdersPreferredVersionsAndExcludesSubresources(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIVersions","versions":["v1"]}`)
		case "/apis":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIGroupList","groups":[{
                "name":"apps","versions":[{"groupVersion":"apps/v2","version":"v2"},{"groupVersion":"apps/v1","version":"v1"}],
                "preferredVersion":{"groupVersion":"apps/v1","version":"v1"}}]}`)
		case "/api/v1":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1",
                "resources":[{"name":"pods/log","kind":"Pod"},{"name":"pods","kind":"Pod","namespaced":true}]}`)
		case "/apis/apps/v1", "/apis/apps/v2":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"`+strings.TrimPrefix(r.URL.Path, "/apis/")+`",
                "resources":[{"name":"deployments","kind":"Deployment","namespaced":true}]}`)
		default:
			t.Errorf("unexpected fixture request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	raw, err := sessionFor(t, server, nil).Call("picker", "discover", nil)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Warning   string
		Resources []struct {
			Resource, Version string
			Preferred         bool
		}
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	rows := result.Resources
	if result.Warning != "" || len(rows) != 3 || rows[0].Resource != "pods" || !rows[0].Preferred ||
		rows[1].Resource != "deployments" || rows[1].Version != "v1" || !rows[1].Preferred ||
		rows[2].Version != "v2" || rows[2].Preferred {
		t.Fatalf("unexpected picker order or warning: %s", raw)
	}
}
