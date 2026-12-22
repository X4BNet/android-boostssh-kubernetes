package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestLiveHelmRecreatedReleaseRejectsEveryReviewedMutation(t *testing.T) {
	s := fixtureSession(t)
	for _, action := range []string{"upgrade", "rollback", "uninstall"} {
		t.Run(action, func(t *testing.T) {
			name := fmt.Sprintf("review-replaced-%d", time.Now().UnixNano())
			args := map[string]any{"namespace": "boostssh-review", "name": name, "archive": fixtureChart(t), "action": "install", "values": "value: original"}
			callFixture(t, s, "helm", args)
			args["action"] = "get"
			var reviewed map[string]any
			json.Unmarshal(callFixture(t, s, "helm", args), &reviewed)
			args["action"] = "uninstall"
			callFixture(t, s, "helm", args)
			args["action"], args["values"] = "install", "value: replacement"
			callFixture(t, s, "helm", args)
			t.Cleanup(func() {
				callFixture(t, s, "helm", map[string]any{"namespace": "boostssh-review", "name": name, "action": "uninstall"})
			})
			args["action"], args["expectedRevision"], args["expectedRelease"], args["revision"] = action, 1, reviewed["reviewedRelease"], 1
			raw, _ := json.Marshal(args)
			if _, err := s.Call("recreated-"+action, "helm", raw); err == nil || !strings.Contains(err.Error(), "changed after review") {
				t.Fatalf("Recreated release accepted by %s: %v", action, err)
			}
			cm, err := s.typed.CoreV1().ConfigMaps("boostssh-review").Get(context.Background(), name, metav1.GetOptions{})
			if err != nil || cm.Data["value"] != "replacement" {
				t.Fatalf("Replacement changed: %v", err)
			}
			secret, err := s.typed.CoreV1().Secrets("boostssh-review").Get(context.Background(), "sh.helm.release.v1."+name+".v1", metav1.GetOptions{})
			if err != nil || secret.Labels["status"] != "deployed" {
				t.Fatalf("Replacement release storage changed: %v", err)
			}
		})
	}
}

func TestLiveMixedProtocolServiceUsesTCPDestination(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	name := fmt.Sprintf("review-mixed-%d", time.Now().UnixNano())
	original, err := s.typed.CoreV1().Services("boostssh-review").Get(ctx, "terminal-fixture", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	service, err := s.typed.CoreV1().Services("boostssh-review").Create(ctx, &core.Service{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: core.ServiceSpec{Selector: original.Spec.Selector, Ports: []core.ServicePort{{Name: "udp", Port: 53, Protocol: core.ProtocolUDP, TargetPort: intstr.FromString("nonexistent-udp")}, {Name: "tcp", Port: 53, Protocol: core.ProtocolTCP, TargetPort: intstr.FromInt32(8080)}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.typed.CoreV1().Services("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	args, _ := json.Marshal(map[string]any{"namespace": "boostssh-review", "service": name, "uid": string(service.UID), "remotePort": 53, "localPort": 0})
	forward, err := s.Forward(args)
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	client := http.Client{Timeout: 10 * time.Second}
	response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/", forward.Port()))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || !bytes.Contains(body, []byte("BoostSSH-forward-ok")) {
		t.Fatalf("TCP destination did not respond: %v", err)
	}
}

func TestLiveOpenedStreamsOutliveOpeningDeadline(t *testing.T) {
	s := fixtureSession(t)
	pods, err := s.typed.CoreV1().Pods("boostssh-review").List(context.Background(), metav1.ListOptions{LabelSelector: "app=terminal-fixture"})
	if err != nil || len(pods.Items) == 0 {
		t.Fatal("Missing terminal fixture", err)
	}
	pod := pods.Items[0]
	execArgs, _ := json.Marshal(map[string]any{"namespace": pod.Namespace, "pod": pod.Name, "uid": string(pod.UID), "container": "shell", "command": []string{"sh", "-c", "printf ready; sleep 32; printf alive"}})
	if err = s.Prepare("review-long-exec"); err != nil {
		t.Fatal(err)
	}
	stream, err := s.ExecOperation("review-long-exec", execArgs)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	result := make(chan string, 1)
	go func() {
		var output strings.Builder
		for {
			chunk, err := stream.Read(65536)
			output.Write(chunk)
			if err != nil {
				result <- output.String()
				return
			}
		}
	}()
	forwardArgs, _ := json.Marshal(map[string]any{"namespace": pod.Namespace, "pod": pod.Name, "uid": string(pod.UID), "remotePort": 8080, "localPort": 0})
	if err = s.Prepare("review-long-forward"); err != nil {
		t.Fatal(err)
	}
	forward, err := s.ForwardOperation("review-long-forward", forwardArgs)
	if err != nil {
		t.Fatal(err)
	}
	defer forward.Close()
	select {
	case output := <-result:
		if output != "readyalive" {
			t.Fatalf("Live exec was cut off by opening deadline: %q", output)
		}
	case <-time.After(45 * time.Second):
		t.Fatal("Exec did not finish")
	}
	response, err := (&http.Client{Timeout: 10 * time.Second}).Get(fmt.Sprintf("http://127.0.0.1:%d/", forward.Port()))
	if err != nil {
		t.Fatal("Live forward was cut off by opening deadline", err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if !bytes.Contains(body, []byte("BoostSSH-forward-ok")) {
		t.Fatal("Live forward response differs")
	}
}

func TestLiveCronJobRunNowKeepsTemplateMetadata(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("review-cron-%d", time.Now().UnixNano())
	suspend := true
	template := batch.JobTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"review": "job-template"}, Annotations: map[string]string{"review.boostssh.test/policy": "required"}},
		Spec:       batch.JobSpec{Template: core.PodTemplateSpec{Spec: core.PodSpec{RestartPolicy: core.RestartPolicyNever, Containers: []core.Container{{Name: "job", Image: "busybox:1.37.0", Command: []string{"true"}}}}}},
	}
	cron, err := s.typed.BatchV1().CronJobs("boostssh-review").Create(ctx, &batch.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: batch.CronJobSpec{Schedule: "0 0 * * *", Suspend: &suspend, JobTemplate: template}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.typed.BatchV1().CronJobs("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	raw := callFixture(t, s, "operation", map[string]any{"group": "batch", "version": "v1", "resource": "cronjobs", "namespace": "boostssh-review", "name": name, "uid": string(cron.UID), "resourceVersion": cron.ResourceVersion, "action": "trigger"})
	var job batch.Job
	if err = json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p := metav1.DeletePropagationBackground
		s.typed.BatchV1().Jobs("boostssh-review").Delete(context.Background(), job.Name, metav1.DeleteOptions{PropagationPolicy: &p})
	})
	current, err := s.typed.BatchV1().Jobs("boostssh-review").Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if current.Labels["review"] != "job-template" || current.Annotations["review.boostssh.test/policy"] != "required" || current.Annotations["cronjob.kubernetes.io/instantiate"] != "manual" {
		t.Fatal("Run now lost required template metadata")
	}
}

func TestLiveRelatedEventsFilterBeforePagination(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	namespace := fmt.Sprintf("review-events-%d", time.Now().UnixNano())
	if _, err := s.typed.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.typed.CoreV1().Namespaces().Delete(context.Background(), namespace, metav1.DeleteOptions{}) })
	for i := 0; i < 402; i++ {
		uid := "target-original"
		if i < 201 {
			uid = "unrelated"
		}
		event := &core.Event{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("event-%03d", i)}, InvolvedObject: core.ObjectReference{Kind: "Pod", Namespace: namespace, Name: "pod", UID: types.UID(uid)}, Reason: "Fixture", Message: fmt.Sprintf("event-%d", i), Type: "Normal"}
		if _, err := s.typed.CoreV1().Events(namespace).Create(ctx, event, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	args := map[string]any{"resource": "events", "version": "v1", "namespace": namespace, "fieldSelector": "involvedObject.uid=target-original"}
	count, pages := 0, 0
	for {
		var result core.EventList
		json.Unmarshal(callFixture(t, s, "list", args), &result)
		pages++
		count += len(result.Items)
		for _, event := range result.Items {
			if string(event.InvolvedObject.UID) != "target-original" {
				t.Fatal("Server selector lost")
			}
		}
		if result.Continue == "" {
			break
		}
		args["continue"] = result.Continue
	}
	if count != 201 || pages != 2 {
		t.Fatalf("Expected 201 matching events across 2 pages, got %d/%d", count, pages)
	}
}

func TestLiveDebugUpdateOnlyPermission(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("review-debug-rbac-%d", time.Now().UnixNano())
	ns := "boostssh-review"
	roles, bindings := s.typed.RbacV1().Roles(ns), s.typed.RbacV1().RoleBindings(ns)
	if _, err := roles.Create(ctx, &rbac.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods/ephemeralcontainers"}, Verbs: []string{"update"}}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { roles.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	if _, err := bindings.Create(ctx, &rbac.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}, RoleRef: rbac.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: name}, Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: "reader", Namespace: ns}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bindings.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	pod, err := s.typed.CoreV1().Pods(ns).Create(ctx, &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: core.PodSpec{Containers: []core.Container{{Name: "shell", Image: "busybox:1.37.0", Command: []string{"sleep", "300"}}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		zero := int64(0)
		s.typed.CoreV1().Pods(ns).Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	})
	// Scheduling and startup update the Pod resourceVersion. Wait for the fixture
	// to settle so this RBAC test does not race those unrelated status writes.
	for {
		pod, err = s.typed.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ready := false
		for _, condition := range pod.Status.Conditions {
			ready = ready || condition.Type == core.PodReady && condition.Status == core.ConditionTrue
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Debug RBAC fixture did not become ready")
		case <-time.After(200 * time.Millisecond):
		}
	}
	config, err := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_FIXTURE"))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseKubeconfig(config)
	if err != nil {
		t.Fatal(err)
	}
	var profiles []map[string]any
	json.Unmarshal(parsed, &profiles)
	token, err := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_READER_TOKEN"))
	if err != nil {
		t.Fatal(err)
	}
	delete(profiles[0], "certificate")
	delete(profiles[0], "key")
	profiles[0]["token"] = strings.TrimSpace(string(token))
	raw, _ := json.Marshal(profiles[0])
	reader, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, verb := range []string{"update", "patch"} {
		access := callFixture(t, reader, "access", map[string]any{"resource": "pods", "subresource": "ephemeralcontainers", "namespace": ns, "name": name, "action": verb})
		if !bytes.Contains(access, []byte(fmt.Sprintf(`"allowed":%t`, verb == "update"))) {
			t.Fatalf("Unexpected %s authorization: %s", verb, access)
		}
	}
	raw, _ = json.Marshal(map[string]any{"namespace": ns, "pod": name, "uid": string(pod.UID), "image": "busybox:1.37.0", "profile": "baseline", "container": "shell"})
	result, err := reader.Debug("update-only-debug", raw)
	if err != nil {
		t.Fatal(err)
	}
	var updated core.Pod
	json.Unmarshal(result, &updated)
	if len(updated.Spec.EphemeralContainers) != 1 {
		t.Fatal("Update-only user could not create ephemeral container")
	}
}
