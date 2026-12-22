package kubernetes

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

func TestEditReviewsAndSavesOnlyChangedStatefulSetFields(t *testing.T) {
	const original = `{
		"apiVersion":"apps/v1","kind":"StatefulSet",
		"metadata":{"name":"db","namespace":"data","uid":"uid-1","resourceVersion":"5"},
		"spec":{"replicas":3,"template":{"spec":{"containers":[{"name":"postgres","image":"db:1"}]}}}
	}`
	const live = `{
		"apiVersion":"apps/v1","kind":"StatefulSet",
		"metadata":{"name":"db","namespace":"data","uid":"uid-1","resourceVersion":"7",
			"managedFields":[{"manager":"kustomize-controller","operation":"Apply"}]},
		"spec":{"replicas":4,"template":{"spec":{"containers":[
			{"name":"postgres","image":"db:1","args":["--live-arg"]},
			{"name":"sidecar","image":"sidecar:1"}]}}}
	}`
	var commits, previews atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/apis/apps/v1/namespaces/data/statefulsets/db" {
			t.Errorf("Unexpected target %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodGet {
			io.WriteString(w, live)
			return
		}
		if r.Method != http.MethodPatch || r.Header.Get("Content-Type") != "application/strategic-merge-patch+json" ||
			r.URL.Query().Has("force") {
			t.Errorf("Expected a regular patch, got %s %s %s", r.Method, r.Header.Get("Content-Type"), r.URL.RawQuery)
		}
		if r.URL.Query().Get("dryRun") == "All" {
			previews.Add(1)
		} else {
			commits.Add(1)
		}
		patch, _ := io.ReadAll(r.Body)
		for _, required := range []string{`"uid":"uid-1"`, `"resourceVersion":"7"`, `"image":"db:2"`} {
			if !strings.Contains(string(patch), required) {
				t.Errorf("Patch lacks %s: %s", required, patch)
			}
		}
		for _, unrelated := range []string{"managedFields", "replicas", "sidecar", "args"} {
			if strings.Contains(string(patch), unrelated) {
				t.Errorf("Patch asserted unrelated field %s: %s", unrelated, patch)
			}
		}
		merged, err := strategicpatch.StrategicMergePatch([]byte(live), patch, appsv1.StatefulSet{})
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Write(merged)
	}))
	defer server.Close()
	session := sessionFor(t, server, nil)
	r := request{
		Group: "apps", Version: "v1", Resource: "statefulsets", Namespace: "data",
		Name: "db", UID: "uid-1", Original: original, Manifest: strings.Replace(original, "db:1", "db:2", 1),
		DryRun: true,
	}
	call := func(id string) []map[string]json.RawMessage {
		t.Helper()
		args, _ := json.Marshal(r)
		result, err := session.Call(id, "edit", args)
		if err != nil {
			t.Fatal(err)
		}
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(result, &rows); err != nil || len(rows) != 1 {
			t.Fatalf("Invalid result: %s", result)
		}
		return rows
	}
	preview := call("preview")[0]
	if previews.Load() != 1 || commits.Load() != 0 || preview["error"] != nil ||
		!strings.Contains(string(preview["before"]), `"resourceVersion":"7"`) {
		t.Fatalf("Preview did not use the live snapshot without writing: %v", preview)
	}
	r.DryRun = false
	r.ResourceVersion = "5"
	if stale := call("stale")[0]; string(stale["stale"]) != "true" || commits.Load() != 0 {
		t.Fatalf("Stale review reached the write: %v", stale)
	}
	r.ResourceVersion = "7"
	applied := call("save")[0]
	if commits.Load() != 1 || applied["error"] != nil {
		t.Fatalf("Reviewed write failed: %v", applied)
	}
	for _, preserved := range []string{`"replicas":4`, `"sidecar:1"`, `"--live-arg"`, `"db:2"`} {
		if !strings.Contains(string(applied["object"]), preserved) {
			t.Errorf("Result lacks %s: %s", preserved, applied["object"])
		}
	}
	r.DryRun = true
	r.Manifest = strings.Replace(r.Manifest, `"name":"db"`, `"name":"other"`, 1)
	if renamed := call("rename")[0]; renamed["error"] == nil || previews.Load() != 1 {
		t.Fatalf("A live edit must not switch targets: %v", renamed)
	}
}

func TestEditDistinguishesStaleRejectedAndUncertainWrites(t *testing.T) {
	const original = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"uid":"uid","namespace":"default","name":"settings","resourceVersion":"7"},"data":{"key":"old"}}`
	for _, tc := range []struct {
		name                      string
		status                    int
		preview, stale, uncertain bool
	}{
		{"unchanged", 0, false, false, false},
		{"conflict", 409, false, true, false},
		{"rejected", 403, false, false, false},
		{"server failure", 500, false, false, true},
		{"preview failure", 500, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var patches atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" {
					io.WriteString(w, original)
					return
				}
				patches.Add(1)
				if r.Method != "PATCH" || tc.status == 0 || (r.URL.Query().Get("dryRun") == "All") != tc.preview {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				w.WriteHeader(tc.status)
				fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d,"message":"fixture"}`, tc.status)
			}))
			defer server.Close()
			req := request{Namespace: "default", Resource: "configmaps", Name: "settings", UID: "uid", ResourceVersion: "7", Original: original, Manifest: original, DryRun: tc.preview}
			if tc.status != 0 {
				req.Manifest = strings.Replace(original, "old", "new", 1)
			}
			args, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := sessionFor(t, server, nil).Call("edit-case", "edit", args)
			if err != nil {
				t.Fatal(err)
			}
			var rows []struct {
				Error, Outcome   string
				Stale, Unchanged bool
			}
			if err := json.Unmarshal(raw, &rows); err != nil || len(rows) != 1 {
				t.Fatalf("bad result %s: %v", raw, err)
			}
			row := rows[0]
			if tc.status == 0 {
				if !row.Unchanged || row.Error != "" || patches.Load() != 0 {
					t.Fatalf("unchanged edit wrote or failed: %s", raw)
				}
			} else if patches.Load() != 1 || row.Error == "" || row.Stale != tc.stale || (row.Outcome != "") != tc.uncertain {
				t.Fatalf("patches=%d result=%s", patches.Load(), raw)
			}
		})
	}
}
