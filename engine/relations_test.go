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
)

func TestRelationsBoundsPagedDiscoveryAndKeepsPartialResults(t *testing.T) {
	var pages atomic.Int32
	var denied atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/namespaces/default/pods/owner":
			io.WriteString(w, `{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadata","metadata":{"uid":"owner-id","name":"owner","namespace":"default"}}`)
		case "/api":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIVersions","versions":["v1"]}`)
		case "/apis":
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIGroupList","groups":[]}`)
		case "/api/v1":
			var resources []map[string]any
			for _, name := range []string{"g", "a", "b", "c", "d", "e", "f"} {
				resources = append(resources, map[string]any{"name": name, "kind": "Child", "namespaced": true, "verbs": []string{"list"}})
			}
			json.NewEncoder(w).Encode(map[string]any{"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "v1", "resources": resources})
		default:
			if !strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/default/") || r.URL.Query().Get("limit") != "200" || !strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadataList") {
				t.Errorf("unexpected list %s", r.URL)
				w.WriteHeader(400)
				return
			}
			// Discovery order varies. Deny the first resource regardless of its name.
			if denied.CompareAndSwap(false, true) {
				w.WriteHeader(http.StatusForbidden)
				io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","message":"fixture denied","code":403}`)
				return
			}
			page := pages.Add(1)
			if page > 50 {
				t.Error("cluster scan limit ignored")
				w.WriteHeader(400)
				return
			}
			cursor := r.URL.Query().Get("continue")
			var index int
			if cursor != "" {
				if _, err := fmt.Sscan(cursor, &index); err != nil || index >= 10 {
					t.Errorf("unexpected continuation %q", cursor)
					w.WriteHeader(400)
					return
				}
			}
			fmt.Fprintf(w, `{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadataList","metadata":{"continue":"%d"},"items":[`, index+1)
			for i := range 200 {
				if i > 0 {
					io.WriteString(w, ",")
				}
				uid := "other"
				if page == 2 && i == 0 {
					uid = "owner-id"
				}
				fmt.Fprintf(w, `{"metadata":{"name":"child-%d-%d","ownerReferences":[{"uid":"%s"}]}}`, page, i, uid)
			}
			io.WriteString(w, "]}")
		}
	}))
	defer server.Close()
	raw, err := sessionFor(t, server, nil).Call("relations-test", "relations", []byte(`{"namespace":"default","resource":"pods","name":"owner","uid":"owner-id"}`))
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Items    []struct{ Name string }
		Warnings []string
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if pages.Load() != 50 || len(result.Items) != 1 || result.Items[0].Name != "child-2-0" {
		t.Fatalf("pages=%d items=%v", pages.Load(), result.Items)
	}
	warnings := strings.Join(result.Warnings, "\n")
	for _, want := range []string{"fixture denied", ": scan limit reached", "Cluster scan limit reached"} {
		if !strings.Contains(warnings, want) {
			t.Errorf("missing warning %q in %s", want, warnings)
		}
	}
}
