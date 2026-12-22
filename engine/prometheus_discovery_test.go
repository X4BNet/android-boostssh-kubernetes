package kubernetes

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPrometheusDiscoveryFollowsServicePages(t *testing.T) {
	requests := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path != "/api/v1/services" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("continue") == "next-page" {
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ServiceList","metadata":{"resourceVersion":"7"},"items":[{"metadata":{"name":"prometheus-main","namespace":"monitoring"}}]}`))
			return
		}
		if r.URL.Query().Get("limit") != "200" {
			t.Errorf("missing page limit: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ServiceList","metadata":{"continue":"next-page","resourceVersion":"7"},"items":[{"metadata":{"name":"unrelated","namespace":"default"}}]}`))
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	raw, err := s.Call("query", "prometheus", []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
		Metadata struct {
			Continue string `json:"continue"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if requests != 2 || len(result.Items) != 1 || result.Items[0].Metadata.Name != "prometheus-main" || result.Metadata.Continue != "" {
		t.Fatalf("incomplete service discovery after %d requests: %s", requests, raw)
	}
}
