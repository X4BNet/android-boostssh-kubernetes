// SPDX-License-Identifier: Apache-2.0
package action

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestBoostSSHDeleteWithResultDelegates(t *testing.T) {
	for _, resource := range []string{"secrets", "configmaps"} {
		t.Run(resource, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "DELETE" || r.URL.Path != "/api/v1/namespaces/fixture/"+resource+"/object" {
					t.Errorf("Unexpected delegated request: %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Success","code":200}`)
			}))
			defer server.Close()
			client := &lazyClient{namespace: "fixture", clientFn: func() (*kubernetes.Clientset, error) { return kubernetes.NewForConfig(&rest.Config{Host: server.URL}) }}
			var result metav1.APIResult
			var err error
			if resource == "secrets" {
				result, err = newSecretClient(client).DeleteWithResult(context.Background(), "object", metav1.DeleteOptions{})
			} else {
				result, err = newConfigMapClient(client).DeleteWithResult(context.Background(), "object", metav1.DeleteOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
			status, e := result.StatusCode()
			if e != nil || status != 200 {
				t.Fatalf("Result lost: %d, %v", status, e)
			}
		})
	}
	sentinel := errors.New("client initialization failed")
	client := &lazyClient{clientFn: func() (*kubernetes.Clientset, error) { return nil, sentinel }}
	for _, call := range []func() (metav1.APIResult, error){
		func() (metav1.APIResult, error) {
			return newSecretClient(client).DeleteWithResult(context.Background(), "object", metav1.DeleteOptions{})
		},
		func() (metav1.APIResult, error) {
			return newConfigMapClient(client).DeleteWithResult(context.Background(), "object", metav1.DeleteOptions{})
		},
	} {
		if result, err := call(); result != nil || !errors.Is(err, sentinel) {
			t.Fatal("Initialization failure was not preserved")
		}
	}
}
