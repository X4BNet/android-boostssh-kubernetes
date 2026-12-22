package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"os"
	"strings"
	"testing"
	"time"
)

func TestLiveControllerFailureReplacementAndDeniedActions(t *testing.T) {
	if os.Getenv("BOOSTSSH_KUBE_ARGO") == "" || os.Getenv("BOOSTSSH_KUBE_FLUX") == "" {
		t.Skip("Controller fixtures required")
	}
	s := fixtureSession(t)
	token, err := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_READER_TOKEN"))
	if err != nil {
		t.Fatal(err)
	}
	config, _ := json.Marshal(connectionConfig{Server: s.config.Host, CA: string(s.config.CAData), Token: strings.TrimSpace(string(token))})
	reader, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, controller := range []string{"argo", "flux"} {
		t.Run(controller, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			r := request{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications", Namespace: "argocd", Name: "boostssh-review", Action: "sync"}
			if controller == "flux" {
				r = request{Group: "kustomize.toolkit.fluxcd.io", Version: "v1", Resource: "kustomizations", Namespace: "flux-system", Name: "boostssh-review", Action: "reconcile"}
			}
			base, err := s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			name := fmt.Sprintf("failure-%d", time.Now().UnixNano())
			object := &unstructured.Unstructured{Object: map[string]any{"apiVersion": base.GetAPIVersion(), "kind": base.GetKind(), "metadata": map[string]any{"name": name, "namespace": r.Namespace}, "spec": base.DeepCopy().Object["spec"]}}
			if controller == "argo" {
				unstructured.SetNestedField(object.Object, "missing-disposable-fixture-path", "spec", "source", "path")
			} else {
				unstructured.SetNestedField(object.Object, "./missing-disposable-fixture-path", "spec", "path")
				unstructured.SetNestedField(object.Object, false, "spec", "suspend")
			}
			created, err := s.resource(r).Create(ctx, object, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			r.Name = name
			r.UID = string(created.GetUID())
			t.Cleanup(func() { s.resource(r).Delete(context.Background(), name, metav1.DeleteOptions{}) })
			explicitFluxOperation(t, s, r)
			for {
				current, err := s.resource(r).Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				failed := false
				if controller == "argo" {
					phase, _, _ := unstructured.NestedString(current.Object, "status", "operationState", "phase")
					failed = phase == "Error" || phase == "Failed"
				} else {
					conditions, _, _ := unstructured.NestedSlice(current.Object, "status", "conditions")
					for _, c := range conditions {
						v := c.(map[string]any)
						if v["type"] == "Ready" && v["status"] == "False" {
							failed = true
						}
					}
				}
				if failed {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("Controller did not report invalid source")
				}
				time.Sleep(250 * time.Millisecond)
			}
			data, _ := json.Marshal(r)
			if _, err = reader.Call("denied-controller", "operation", data); !apierrors.IsForbidden(err) {
				t.Fatalf("Denied controller action: %v", err)
			}
			// A recreated controller resource must never accept an action from the old selection.
			if err = s.resource(r).Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			for {
				_, err = s.resource(r).Get(ctx, name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					break
				}
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
				time.Sleep(50 * time.Millisecond)
			}
			replacement, err := s.resource(r).Create(ctx, object, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if replacement.GetUID() == created.GetUID() {
				t.Fatal("Fixture resource was not replaced")
			}
			if _, err = s.Call("stale-controller", "operation", data); err == nil || !strings.Contains(err.Error(), "identity changed") {
				t.Fatalf("Stale controller selection accepted: %v", err)
			}
		})
	}
	if _, err = s.Call("absent-controller", "list", []byte(`{"group":"missing.boostssh.test","version":"v1","resource":"applications","namespace":"boostssh-review"}`)); !apierrors.IsNotFound(err) {
		t.Fatalf("Absent controller should be unavailable: %v", err)
	}
}
