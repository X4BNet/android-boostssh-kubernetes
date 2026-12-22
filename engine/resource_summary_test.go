package kubernetes

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

func TestResourceSummaryOmitsPayloadButPreservesPresentation(t *testing.T) {
	object := unstructured.Unstructured{Object: map[string]interface{}{}}
	if err := json.Unmarshal([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"default","uid":"u","resourceVersion":"12","labels":{"app":"web"},"annotations":{"secret":"private"},"managedFields":[{"huge":"payload"}]},"spec":{"nodeName":"node","containers":[{"name":"web","image":"image","env":[{"value":"private"}],"resources":{"requests":{"cpu":"1","memory":"1Gi"}}}]},"status":{"phase":"Running","containerStatuses":[{"name":"web","ready":true,"restartCount":3,"state":{"waiting":{"reason":"CrashLoopBackOff","message":"private"}}}]}}`), &object.Object); err != nil {
		t.Fatal(err)
	}
	projected := resourceSummary(object)
	data, err := marshalSummary(projected)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"private", "managedFields", "annotations", "image", "env", "message"} {
		if bytes.Contains(data, []byte(forbidden)) {
			t.Fatalf("retained %s: %s", forbidden, data)
		}
	}
	for _, wanted := range []string{"CrashLoopBackOff", "restartCount", "resourceVersion", "nodeName", "1Gi"} {
		if !bytes.Contains(data, []byte(wanted)) {
			t.Fatalf("lost %s: %s", wanted, data)
		}
	}
	if _, ok := object.Object["boostsshSummary"]; ok {
		t.Fatal("projection mutated API object")
	}
}

func TestSummaryListNegotiatesMetadataAndGetReturnsFullObject(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(map[bool]string{false: "metadata", true: "fallback"}[fallback], func(t *testing.T) {
			listRequests := 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/configmaps/large") {
					io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"large","uid":"u"},"data":{"value":"full detail"}}`)
					return
				}
				listRequests++
				if listRequests == 1 {
					if !strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadata") {
						t.Error("list fetched full payload")
					}
					if fallback {
						w.WriteHeader(406)
						io.WriteString(w, `{"kind":"Status","apiVersion":"v1","reason":"NotAcceptable","code":406}`)
						return
					}
					io.WriteString(w, `{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadataList","metadata":{"resourceVersion":"11","continue":"next"},"items":[{"metadata":{"name":"large","namespace":"default","uid":"u","resourceVersion":"10","labels":{"app":"test"}}}]}`)
				} else {
					io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"11","continue":"next"},"items":[{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"large","namespace":"default","uid":"u","resourceVersion":"10"},"data":{"value":"`+strings.Repeat("x", 64*1024)+`"}}]}`)
				}
			}))
			defer server.Close()
			config, _ := json.Marshal(connectionConfig{Server: server.URL, Insecure: true})
			session, err := Open(config)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			result, err := session.Call("list", "list", []byte(`{"resource":"configmaps","namespace":"default","summary":true}`))
			if err != nil {
				t.Fatal(err)
			}
			if len(result) > 1024 || bytes.Contains(result, []byte(`"data"`)) || !bytes.Contains(result, []byte(`"continue":"next"`)) {
				t.Fatalf("unexpected summary: %s", result)
			}
			full, err := session.Call("get", "get", []byte(`{"resource":"configmaps","namespace":"default","name":"large"}`))
			if err != nil || !bytes.Contains(full, []byte("full detail")) {
				t.Fatalf("detail: %s %v", full, err)
			}
		})
	}
}

func TestWatchSummaryPreservesErrorsBookmarksAndIdentity(t *testing.T) {
	r := request{Summary: true, Resource: "secrets"}
	object := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "secret", UID: "u", ResourceVersion: "9"}}
	for _, kind := range []watch.EventType{watch.Added, watch.Modified, watch.Deleted} {
		event := summaryEvent(r, watch.Event{Type: kind, Object: object})
		summary, ok := event.Object.(*unstructured.Unstructured)
		if !ok || summary.GetUID() != "u" || summary.GetKind() != "Secret" || event.Type != kind {
			t.Fatalf("bad event: %#v", event)
		}
	}
	for _, kind := range []watch.EventType{watch.Error, watch.Bookmark} {
		if summaryEvent(r, watch.Event{Type: kind, Object: object}).Object != object {
			t.Fatal("changed control event")
		}
	}
	if _, err := marshalSummary(map[string]string{"labels": strings.Repeat("x", summaryResponseLimit)}); err == nil {
		t.Fatal("unbounded JNI response")
	}
}

func TestMetricsResourceSummaryKeepsObservedUsage(t *testing.T) {
	object := unstructured.Unstructured{Object: map[string]interface{}{}}
	if err := json.Unmarshal([]byte(`{"apiVersion":"metrics.k8s.io/v1beta1","kind":"PodMetrics","metadata":{"name":"web"},"timestamp":"2026-12-04T00:00:00Z","window":"30s","containers":[{"name":"web","usage":{"cpu":"12m","memory":"20Mi"}}]}`), &object.Object); err != nil {
		t.Fatal(err)
	}
	summary := resourceSummary(object)
	data, err := marshalSummary(summary)
	if err != nil || !bytes.Contains(data, []byte("20Mi")) || !bytes.Contains(data, []byte("timestamp")) {
		t.Fatalf("lost metrics observations: %s %v", data, err)
	}
}
