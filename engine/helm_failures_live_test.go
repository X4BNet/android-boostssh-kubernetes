package kubernetes

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLiveInvalidHelmChartsDoNotCreateReleasesOrResources(t *testing.T) {
	s := fixtureSession(t)
	chart := "apiVersion: v2\nname: fixture\nversion: 0.1.0\n"
	for _, tc := range []struct{ name, archive, values string }{
		{"malformed", base64.StdEncoding.EncodeToString([]byte("not a gzip archive")), ""},
		{"traversal", fixtureChartFiles(t, map[string]string{"fixture/Chart.yaml": chart, "fixture/../../outside": "must not be extracted"}), ""},
		{"template", fixtureChartFiles(t, map[string]string{"fixture/Chart.yaml": chart, "fixture/templates/bad.yaml": "{{ fail \"fixture template error\" }}"}), ""},
		{"values", fixtureChart(t), "value: [unterminated"},
		{"dependency", fixtureChartFiles(t, map[string]string{"fixture/Chart.yaml": chart + "dependencies:\n- name: absent\n  version: 1.0.0\n  repository: https://example.invalid\n"}), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("boostssh-invalid-%d", time.Now().UnixNano())
			args, _ := json.Marshal(map[string]interface{}{"action": "install", "namespace": "boostssh-review", "name": name, "archive": tc.archive, "values": tc.values})
			if _, err := s.Call("invalid-chart-"+name, "helm", args); err == nil {
				t.Fatal("Invalid chart accepted")
			}
			secrets, err := s.typed.CoreV1().Secrets("boostssh-review").List(context.Background(), metav1.ListOptions{LabelSelector: "owner=helm,name=" + name})
			if err != nil || len(secrets.Items) != 0 {
				t.Fatalf("Failed validation persisted a release: %v", err)
			}
			objects, err := s.typed.CoreV1().ConfigMaps("boostssh-review").List(context.Background(), metav1.ListOptions{FieldSelector: "metadata.name=" + name})
			if err != nil || len(objects.Items) != 0 {
				t.Fatalf("Failed validation persisted a resource: %v", err)
			}
		})
	}
}

func TestLiveHelmHookFailureTimeoutAndCancellation(t *testing.T) {
	s := fixtureSession(t)
	for _, mode := range []string{"failed", "timeout", "cancel", "cancel-2", "cancel-3", "cancel-4", "cancel-5"} {
		t.Run(mode, func(t *testing.T) {
			name := fmt.Sprintf("hook-%s-%d", mode, time.Now().UnixNano())
			command := "sleep 300"
			if mode == "failed" {
				command = "exit 1"
			}
			hook := fmt.Sprintf("apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: %s\n  annotations:\n    helm.sh/hook: pre-install\nspec:\n  backoffLimit: 0\n  template:\n    spec:\n      restartPolicy: Never\n      containers:\n      - name: fixture\n        image: busybox:1.37.0\n        command: [sh, -c, '%s']\n", name, command)
			archive := fixtureChartFiles(t, map[string]string{"fixture/Chart.yaml": "apiVersion: v2\nname: fixture\nversion: 0.1.0\n", "fixture/templates/hook.yaml": hook})
			timeout := 30
			if mode == "timeout" {
				timeout = 3
			}
			args, _ := json.Marshal(map[string]any{"action": "install", "namespace": "boostssh-review", "name": name, "archive": archive, "timeoutSeconds": timeout})
			t.Cleanup(func() {
				data, _ := json.Marshal(map[string]any{"action": "uninstall", "namespace": "boostssh-review", "name": name, "timeoutSeconds": 10})
				s.Call("cleanup-"+name, "helm", data)
				policy := metav1.DeletePropagationForeground
				zero := int64(0)
				s.typed.BatchV1().Jobs("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{PropagationPolicy: &policy, GracePeriodSeconds: &zero})
			})
			done := make(chan error, 1)
			go func() { _, err := s.Call(name, "helm", args); done <- err }()
			var cancelledAt time.Time
			if strings.HasPrefix(mode, "cancel") {
				deadline := time.Now().Add(30 * time.Second)
				for {
					if _, err := s.typed.BatchV1().Jobs("boostssh-review").Get(context.Background(), name, metav1.GetOptions{}); err == nil {
						break
					}
					if time.Now().After(deadline) {
						s.Cancel(name)
						t.Fatal("Hook never started")
					}
					time.Sleep(100 * time.Millisecond)
				}
				cancelledAt = time.Now()
				s.Cancel(name)
			}
			select {
			case err := <-done:
				if !cancelledAt.IsZero() && time.Since(cancelledAt) > 5*time.Second {
					t.Fatal("Cancellation did not promptly stop Helm's worker")
				}
				if err == nil || err == io.EOF {
					t.Fatalf("%s hook incorrectly succeeded", mode)
				}
			case <-time.After(40 * time.Second):
				s.Cancel(name)
				t.Fatal("Helm hook did not honor timeout/cancellation")
			}
			read, _ := json.Marshal(map[string]any{"action": "get", "namespace": "boostssh-review", "name": name})
			raw, err := s.Call("inspect-"+name, "helm", read)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), `"status":"deployed"`) {
				t.Fatal("Failed hook marked release deployed")
			}
		})
	}
}
