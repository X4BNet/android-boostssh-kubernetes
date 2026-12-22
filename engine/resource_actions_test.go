package kubernetes

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func TestReviewedDeleteOptions(t *testing.T) {
	var mu sync.Mutex
	var requests []metav1.DeleteOptions
	var denial string
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodDelete || r.URL.Path != "/api/v1/namespaces/shop/pods/api" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var options metav1.DeleteOptions
		if err := json.NewDecoder(r.Body).Decode(&options); err != nil {
			t.Error(err)
		}
		mu.Lock()
		requests = append(requests, options)
		message := denial
		mu.Unlock()
		if message != "" {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": "v1", "kind": "Status", "status": "Failure",
				"code": 400, "reason": "BadRequest", "message": message,
			})
			return
		}
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Success"}`)
	}))
	defer controller.Close()
	client, err := dynamic.NewForConfig(&rest.Config{Host: controller.URL})
	if err != nil {
		t.Fatal(err)
	}
	session := Session{client: client}
	target := request{Resource: "pods", Namespace: "shop", Name: "api",
		UID: "pod-uid", ExpectedResourceVersion: "42", DryRun: true}
	for _, force := range []bool{false, true} {
		target.ForceDelete = force
		if _, err := session.deleteResource(t.Context(), target); err != nil {
			t.Fatal(err)
		}
	}
	target.DryRun = false
	if _, err := session.deleteResource(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	invalid := target
	invalid.Resource = "deployments"
	if _, err := session.deleteResource(t.Context(), invalid); err == nil {
		t.Fatal("force accepted for a Deployment")
	}
	invalid = target
	invalid.ExpectedResourceVersion = ""
	if _, err := session.deleteResource(t.Context(), invalid); err == nil {
		t.Fatal("force accepted without a reviewed version")
	}
	mu.Lock()
	observed := append([]metav1.DeleteOptions(nil), requests...)
	mu.Unlock()
	if len(observed) != 3 {
		t.Fatalf("sent %d delete calls, want 3", len(observed))
	}
	for i, options := range observed {
		if options.Preconditions == nil || options.Preconditions.UID == nil ||
			*options.Preconditions.UID != "pod-uid" || options.Preconditions.ResourceVersion == nil ||
			*options.Preconditions.ResourceVersion != "42" || options.PropagationPolicy == nil ||
			*options.PropagationPolicy != metav1.DeletePropagationBackground {
			t.Fatalf("call %d missing reviewed protection: %+v", i, options)
		}
		if (i < 2) != (len(options.DryRun) == 1 && options.DryRun[0] == metav1.DryRunAll) {
			t.Fatalf("call %d incorrect dry run: %v", i, options.DryRun)
		}
		if i == 0 && options.GracePeriodSeconds != nil ||
			i != 0 && (options.GracePeriodSeconds == nil || *options.GracePeriodSeconds != 0) {
			t.Fatalf("call %d incorrect grace period: %v", i, options.GracePeriodSeconds)
		}
	}

	mu.Lock()
	denial = `admission webhook "fixture.local" does not support dry run`
	mu.Unlock()
	target.DryRun = true
	result, err := session.deleteResource(t.Context(), target)
	if err != nil || !result.(map[string]bool)["dryRunUnavailable"] {
		t.Fatalf("unsupported dry run result: %v, %v", result, err)
	}
	mu.Lock()
	denial = `admission webhook "fixture.local" denied the request: does not support dry run`
	mu.Unlock()
	if _, err := session.deleteResource(t.Context(), target); err == nil {
		t.Fatal("admission denial was misclassified as dry-run unavailability")
	}
}

func TestFindResourcesReturnsMetadataAndCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if r.URL.Path != "/api/v1/namespaces/shop/secrets" || query.Get("limit") != "100" ||
			query.Get("fieldSelector") != "metadata.name=api" || query.Get("continue") != "page-two" {
			t.Errorf("unexpected metadata list request: %s", r.URL)
		}
		if !strings.Contains(r.Header.Get("Accept"), "PartialObjectMetadataList") {
			t.Errorf("expected metadata-only request, got %s", r.Header.Get("Accept"))
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"meta.k8s.io/v1","kind":"PartialObjectMetadataList","metadata":{"continue":"page-three"},"items":[{"metadata":{"name":"api","uid":"uid","namespace":"shop","annotations":{"private":"ignored"}}}]}`)
	}))
	defer server.Close()
	session := Session{config: &rest.Config{Host: server.URL}, httpClient: server.Client()}
	value, err := session.findResources(t.Context(), request{
		Resource: "secrets", Namespace: "shop", Name: "api", Continue: "page-two",
	})
	if err != nil {
		t.Fatal(err)
	}
	output, _ := json.Marshal(value)
	if string(output) != `{"continue":"page-three","items":[{"name":"api","namespace":"shop","uid":"uid"}]}` {
		t.Fatalf("unexpected search page %s", output)
	}
}

func TestWorkloadPodsRequiresMatchingControllerUID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/apis/apps/v1/namespaces/shop/deployments/api":
			fmt.Fprint(w, `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"uid":"deployment-uid","name":"api","namespace":"shop"},"spec":{"selector":{"matchLabels":{"app":"api"}}}}`)
		case "/apis/apps/v1/namespaces/shop/replicasets":
			fmt.Fprint(w, `{"apiVersion":"apps/v1","kind":"ReplicaSetList","items":[
			    {"metadata":{"uid":"ours","ownerReferences":[{"uid":"deployment-uid","controller":true}]}},
			    {"metadata":{"uid":"theirs","ownerReferences":[{"uid":"other-deployment","controller":true}]}}
			]}`)
		case "/api/v1/namespaces/shop/pods":
			if r.URL.Query().Get("labelSelector") != "app=api" {
				t.Errorf("unexpected selector: %s", r.URL)
			}
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[
			    {"metadata":{"uid":"1","name":"ours","ownerReferences":[{"uid":"ours","controller":true}]}},
			    {"metadata":{"uid":"2","name":"unrelated","ownerReferences":[{"uid":"theirs","controller":true}]}},
			    {"metadata":{"uid":"3","name":"non-controller","ownerReferences":[{"uid":"ours","controller":false}]}}
			]}`)
		default:
			t.Errorf("unexpected request: %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	session := Session{client: client}
	value, err := session.workloadPods(t.Context(), request{
		Group: "apps", Resource: "deployments", Namespace: "shop", Name: "api", UID: "deployment-uid",
	})
	if err != nil {
		t.Fatal(err)
	}
	output, _ := json.Marshal(value)
	if !strings.Contains(string(output), `"name":"ours"`) ||
		strings.Contains(string(output), "unrelated") || strings.Contains(string(output), "non-controller") {
		t.Fatalf("unexpected owned pod page %s", output)
	}
}
