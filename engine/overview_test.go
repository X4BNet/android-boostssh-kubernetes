package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOverviewSnapshotOmitsSpecsAndAnnotationsButKeepsReadiness(t *testing.T) {
	item := unstructured.Unstructured{Object: map[string]interface{}{}}
	json.Unmarshal([]byte(`{"kind":"Deployment","metadata":{"name":"example","uid":"target","annotations":{"credential":"private-annotation"}},"spec":{"replicas":2,"template":{"spec":{"containers":[{"env":[{"value":"private-env"}]}]}}},"status":{"observedGeneration":2,"availableReplicas":2,"conditions":[{"type":"Progressing","status":"False","reason":"ProgressDeadlineExceeded","message":"private-message"}]}}`), &item.Object)
	result := overviewObject("deployments", item)
	raw, _ := json.Marshal(result)
	if strings.Contains(string(raw), "private-") || !strings.Contains(string(raw), "ProgressDeadlineExceeded") || result.GetUID() != "target" {
		t.Fatalf("unsafe/incomplete dashboard snapshot: %s", raw)
	}
}

func TestOverviewNodeCapacityIsLimitedToAllocatableCPUAndMemory(t *testing.T) {
	item := unstructured.Unstructured{Object: map[string]interface{}{}}
	if err := json.Unmarshal([]byte(`{"kind":"Node","metadata":{"name":"one"},"status":{"allocatable":{"cpu":"2","memory":"2Gi","private-resource":"private-value"},"nodeInfo":{"machineID":"private-machine"}},"spec":{"providerID":"private-provider"}}`), &item.Object); err != nil {
		t.Fatal(err)
	}
	result := overviewObject("nodes", item)
	raw, _ := json.Marshal(result)
	if cpu, _, _ := unstructured.NestedString(result.Object, "status", "allocatable", "cpu"); cpu != "2" {
		t.Fatalf("missing capacity: %s", raw)
	}
	if memory, _, _ := unstructured.NestedString(result.Object, "status", "allocatable", "memory"); memory != "2Gi" || strings.Contains(string(raw), "private-") {
		t.Fatalf("unsafe or incomplete capacity snapshot: %s", raw)
	}
	other, _ := json.Marshal(overviewObject("pods", item))
	if strings.Contains(string(other), "allocatable") {
		t.Fatalf("node capacity leaked to unrelated summary: %s", other)
	}
}

func TestOverviewPagesControllerCountsAndPreservesScope(t *testing.T) {
	requests := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/apis/apps/v1/namespaces/shop/statefulsets" {
			t.Errorf("wrong route %s", r.URL.Path)
		}
		requests++
		if r.URL.Query().Get("continue") == "" {
			fmt.Fprint(w, `{"kind":"List","apiVersion":"v1","metadata":{"continue":"next"},"items":[{"metadata":{"name":"one"}}]}`)
		} else {
			fmt.Fprint(w, `{"kind":"List","apiVersion":"v1","items":[{"metadata":{"name":"two"}}]}`)
		}
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	raw, err := s.Call("dashboard", "overview", []byte(`{"resource":"statefulsets","namespace":"shop"}`))
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]struct {
		Items    []any `json:"items"`
		Overview struct {
			Complete bool `json:"complete"`
		} `json:"overview"`
	}
	if err = json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if requests != 2 || len(result) != 1 || len(result["statefulsets"].Items) != 2 || !result["statefulsets"].Overview.Complete {
		t.Fatalf("unexpected paginated overview: %s", raw)
	}
}

func TestOverviewPageFailureRetainsExplicitlyPartialCounts(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("continue") != "" {
			w.WriteHeader(403)
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","code":403,"reason":"Forbidden","message":"fixture private body"}`)
			return
		}
		fmt.Fprint(w, `{"kind":"List","apiVersion":"v1","metadata":{"continue":"next"},"items":[{"metadata":{"name":"one"}}]}`)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	raw, err := s.Call("partial", "overview", []byte(`{"resource":"pods"}`))
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]map[string]any
	json.Unmarshal(raw, &result)
	meta := result["pods"]["overview"].(map[string]any)
	if meta["complete"] != false || meta["reason"] != "Access denied" || strings.Contains(string(raw), "private body") {
		t.Fatalf("partial/error state lost: %s", raw)
	}
}

func TestOverviewWarningsHaveExplicitWindowAndNewestFirst(t *testing.T) {
	now := time.Now().UTC()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("fieldSelector") != "type=Warning" {
			t.Error("warnings must be selected")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"kind":"List","apiVersion":"v1","items":[{"type":"Warning","metadata":{"name":"old"},"lastTimestamp":%q},{"type":"Warning","metadata":{"name":"recent"},"lastTimestamp":%q},{"type":"Normal","lastTimestamp":%q},{"type":"Warning","metadata":{"name":"newest"},"series":{"lastObservedTime":%q}}]}`, now.Add(-2*time.Hour).Format(time.RFC3339), now.Add(-time.Minute).Format(time.RFC3339), now.Format(time.RFC3339), now.Format(time.RFC3339))
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	raw, err := s.Call("warnings", "overview", []byte(`{"resource":"events","namespace":"shop"}`))
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	json.Unmarshal(raw, &result)
	if len(result["events"].Items) != 2 || result["events"].Items[0].Metadata.Name != "newest" {
		t.Fatalf("wrong warning selection: %s", raw)
	}
}

func TestOverviewCancellationAndUnknownSection(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if _, err := s.overview(context.Background(), request{Resource: "not-a-section"}); err == nil {
		t.Fatal("unknown section accepted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := s.overview(ctx, request{Resource: "nodeMetrics"}); err == nil {
		t.Fatal("canceled read looked successful")
	}
}
