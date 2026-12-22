package kubernetes

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"net/http"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestLiveDrainRespectsDisruptionBudget(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	name := fmt.Sprintf("boostssh-drain-review-%d", time.Now().UnixNano())
	node, err := s.typed.CoreV1().Nodes().Create(ctx, &core.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		zero := int64(0)
		s.typed.CoreV1().Pods("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
		s.typed.PolicyV1().PodDisruptionBudgets("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{})
		s.typed.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	pod, err := s.typed.CoreV1().Pods("boostssh-review").Create(ctx, &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "boostssh-review", Labels: map[string]string{"drain-review": name}}, Spec: core.PodSpec{NodeName: name, Containers: []core.Container{{Name: "fixture", Image: "busybox:1.37.0"}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status = core.PodStatus{Phase: core.PodRunning, Conditions: []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}}
	if _, err = s.typed.CoreV1().Pods("boostssh-review").UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	minimum := intstr.FromInt32(1)
	if _, err = s.typed.PolicyV1().PodDisruptionBudgets("boostssh-review").Create(ctx, &policy.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: policy.PodDisruptionBudgetSpec{MinAvailable: &minimum, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"drain-review": name}}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for {
		pdb, e := s.typed.PolicyV1().PodDisruptionBudgets("boostssh-review").Get(ctx, name, metav1.GetOptions{})
		if e != nil {
			t.Fatal(e)
		}
		if pdb.Status.ExpectedPods == 1 && pdb.Status.DisruptionsAllowed == 0 && pdb.Status.ObservedGeneration == pdb.Generation {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
	}
	args := map[string]interface{}{"resource": "nodes", "name": name, "uid": string(node.UID), "action": "drain", "force": true, "timeoutSeconds": 2}
	data, _ := json.Marshal(args)
	// Node-controller status updates can race the initial cordon. A confirmed
	// 409 has made no drain write; simulate an explicit refresh, never retry an
	// unknown outcome or an eviction that has already begun.
	for attempt := 0; attempt < 5; attempt++ {
		_, err = s.Call(fmt.Sprintf("blocked-drain-%d", attempt), "operation", data)
		if !apierrors.IsConflict(err) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err == nil {
		t.Fatal("Drain unexpectedly bypassed disruption budget")
	} else {
		t.Logf("Blocked drain: %v", err)
	}
	remaining, err := s.typed.CoreV1().Pods("boostssh-review").Get(ctx, name, metav1.GetOptions{})
	if err != nil || remaining.DeletionTimestamp != nil {
		t.Fatal("Protected pod was evicted")
	}
	current, err := s.typed.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if err != nil || !current.Spec.Unschedulable {
		t.Fatalf("Interrupted drain did not remain cordoned (node read: %v)", err)
	}
	args["action"] = "uncordon"
	callFixture(t, s, "operation", args)
}

func TestLivePaginationWatchAndRecreatedIdentity(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	namespace := fmt.Sprintf("boostssh-pages-%d", time.Now().UnixNano())
	if _, err := s.typed.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.typed.CoreV1().Namespaces().Delete(context.Background(), namespace, metav1.DeleteOptions{}) })
	var first *core.ConfigMap
	for i := 0; i < 2505; i++ {
		object, err := s.typed.CoreV1().ConfigMaps(namespace).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("item-%03d", i), Labels: map[string]string{"boostssh-review": "pagination"}}, Data: map[string]string{"value": "original", "padding": strings.Repeat("x", 1024)}}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = object
		}
	}
	var page core.ConfigMapList
	json.Unmarshal(callFixture(t, s, "list", map[string]string{"resource": "configmaps", "namespace": namespace, "selector": "boostssh-review=pagination"}), &page)
	if len(page.Items) != 200 || page.Continue == "" {
		t.Fatalf("Expected bounded first page: %d items", len(page.Items))
	}
	runtime.GC()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	baseline, peak := memory.HeapAlloc, memory.HeapAlloc
	started := time.Now()
	for sweep := 0; sweep < 5; sweep++ {
		cursor := ""
		seen := map[string]bool{}
		for {
			var batch core.ConfigMapList
			json.Unmarshal(callFixture(t, s, "list", map[string]string{"resource": "configmaps", "namespace": namespace, "selector": "boostssh-review=pagination", "continue": cursor}), &batch)
			if len(batch.Items) > 200 {
				t.Fatal("Unbounded resource page")
			}
			for _, item := range batch.Items {
				id := string(item.UID)
				if seen[id] {
					t.Fatal("Duplicate paginated resource")
				}
				seen[id] = true
			}
			runtime.ReadMemStats(&memory)
			if memory.HeapAlloc > peak {
				peak = memory.HeapAlloc
			}
			cursor = batch.Continue
			if cursor == "" {
				break
			}
		}
		if len(seen) != 2505 {
			t.Fatalf("Missing resources in sweep %d: %d", sweep, len(seen))
		}
	}
	t.Logf("Five complete 2505-resource sweeps: %s, sampled Go heap delta %d bytes", time.Since(started), peak-baseline)
	if peak-baseline > 256*1024*1024 {
		t.Fatal("Paginated scans retained more than 256 MiB")
	}
	args, _ := json.Marshal(map[string]string{"resource": "configmaps", "namespace": namespace, "selector": "boostssh-review=pagination", "resourceVersion": page.ResourceVersion})
	stream, err := s.Watch(args)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	timer := time.AfterFunc(10*time.Second, stream.Close)
	defer timer.Stop()
	if _, err = s.typed.CoreV1().ConfigMaps(namespace).Patch(ctx, first.Name, types.MergePatchType, []byte(`{"data":{"value":"watch-marker"}}`), metav1.PatchOptions{}); err != nil {
		t.Fatal(err)
	}
	var event bytes.Buffer
	for !strings.Contains(event.String(), "watch-marker") {
		data, e := stream.Read(65536)
		if e != nil {
			t.Fatalf("Watch did not recover list version: %v", e)
		}
		event.Write(data)
		if event.Len() > 1024*1024 {
			t.Fatal("Unbounded watch result")
		}
	}
	stream.Close()
	if err = s.typed.CoreV1().ConfigMaps(namespace).Delete(ctx, first.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.typed.CoreV1().ConfigMaps(namespace).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: first.Name}, Data: map[string]string{"value": "replacement"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	stale, _ := json.Marshal(map[string]string{"resource": "configmaps", "namespace": namespace, "selector": "boostssh-review=pagination", "name": first.Name, "uid": string(first.UID)})
	if _, err = s.Call("stale-delete", "delete", stale); err == nil {
		t.Fatal("Stale selection deleted recreated resource")
	}
	current, err := s.typed.CoreV1().ConfigMaps(namespace).Get(ctx, first.Name, metav1.GetOptions{})
	if err != nil || current.Data["value"] != "replacement" {
		t.Fatal("Replacement was changed")
	}
}

func TestLiveRestrictedAccount(t *testing.T) {
	path := os.Getenv("BOOSTSSH_KUBE_READER_TOKEN")
	if path == "" {
		t.Skip("reader fixture token required")
	}
	token, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	config, e := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_FIXTURE"))
	if e != nil {
		t.Fatal(e)
	}
	parsed, e := ParseKubeconfig(config)
	if e != nil {
		t.Fatal(e)
	}
	var profiles []map[string]interface{}
	json.Unmarshal(parsed, &profiles)
	p := profiles[0]
	delete(p, "certificate")
	delete(p, "key")
	p["token"] = strings.TrimSpace(string(token))
	raw, _ := json.Marshal(p)
	s, e := Open(raw)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	callFixture(t, s, "list", map[string]string{"resource": "pods", "namespace": "boostssh-review"})
	access := callFixture(t, s, "access", map[string]string{"resource": "pods", "namespace": "boostssh-review", "action": "delete"})
	if !bytes.Contains(access, []byte(`"allowed":false`)) {
		t.Fatal("restricted permission was not denied")
	}
	logs := callFixture(t, s, "access", map[string]string{"resource": "pods", "subresource": "log", "namespace": "boostssh-review", "action": "get"})
	exec := callFixture(t, s, "access", map[string]string{"resource": "pods", "subresource": "exec", "namespace": "boostssh-review", "action": "create"})
	if !bytes.Contains(logs, []byte(`"allowed":true`)) || !bytes.Contains(exec, []byte(`"allowed":false`)) {
		t.Fatal("Subresource permissions were not distinguished")
	}
	if _, e = s.Call("secrets", "list", []byte(`{"resource":"secrets","namespace":"boostssh-review"}`)); e == nil || !strings.Contains(e.Error(), "forbidden") {
		t.Fatal("restricted secret read must be forbidden")
	}
}

func TestLiveArgoSyncAndResourceOwnership(t *testing.T) {
	if os.Getenv("BOOSTSSH_KUBE_ARGO") == "" {
		t.Skip("Argo CD fixture is opt-in")
	}
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	r := request{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications", Namespace: "argocd", Name: "boostssh-review"}
	app, err := s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r.UID = string(app.GetUID())
	r.Action = "hardRefresh"
	callFixture(t, s, "operation", r)
	r.Action = "sync"
	callFixture(t, s, "operation", r)
	for {
		app, err = s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		phase, _, _ := unstructured.NestedString(app.Object, "status", "operationState", "phase")
		if phase == "Failed" || phase == "Error" {
			t.Fatalf("Argo sync failed: %v", app.Object["status"])
		}
		if phase == "Succeeded" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Argo sync did not complete")
		case <-time.After(time.Second):
		}
	}
	history, _, _ := unstructured.NestedSlice(app.Object, "status", "history")
	if len(history) == 0 {
		t.Fatal("Argo did not record deployment history")
	}
	deploy, err := s.typed.AppsV1().Deployments("boostssh-review").Get(ctx, "gitops-review", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var relations struct {
		Items    []map[string]interface{} `json:"items"`
		Warnings []string                 `json:"warnings"`
	}
	for {
		raw := callFixture(t, s, "relations", request{Group: "apps", Version: "v1", Resource: "deployments", Namespace: deploy.Namespace, Name: deploy.Name, UID: string(deploy.UID)})
		if err := json.Unmarshal(raw, &relations); err != nil {
			t.Fatal(err)
		}
		if len(relations.Items) > 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Owned ReplicaSet missing")
		case <-time.After(time.Second):
		}
	}
	if relations.Items[0]["kind"] != "ReplicaSet" {
		t.Fatal("Deployment ownership did not resolve ReplicaSet")
	}
	if len(relations.Warnings) > 0 {
		t.Logf("Ownership discovery warnings: %v", relations.Warnings)
	}
}

func TestLiveFluxReconcileSuspendAndInventory(t *testing.T) {
	if os.Getenv("BOOSTSSH_KUBE_FLUX") == "" {
		t.Skip("Flux fixture is opt-in")
	}
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	r := request{Group: "kustomize.toolkit.fluxcd.io", Version: "v1", Resource: "kustomizations", Namespace: "flux-system", Name: "boostssh-review"}
	object, err := s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r.UID = string(object.GetUID())
	r.Action = "suspend"
	explicitFluxOperation(t, s, r)
	t.Cleanup(func() { r.Action = "unsuspend"; explicitFluxOperation(t, s, r) })
	object, err = s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	suspended, _, _ := unstructured.NestedBool(object.Object, "spec", "suspend")
	if !suspended {
		t.Fatal("Flux suspension did not persist")
	}
	r.Action = "unsuspend"
	explicitFluxOperation(t, s, r)
	r.Action = "reconcile"
	explicitFluxOperation(t, s, r)
	for {
		object, err = s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		requested := object.GetAnnotations()["reconcile.fluxcd.io/requestedAt"]
		handled, _, _ := unstructured.NestedString(object.Object, "status", "lastHandledReconcileAt")
		inventory, _, _ := unstructured.NestedSlice(object.Object, "status", "inventory", "entries")
		if requested != "" && handled == requested && len(inventory) >= 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Flux reconciliation did not report its inventory")
		case <-time.After(time.Second):
		}
	}
	revision, _, _ := unstructured.NestedString(object.Object, "status", "lastAppliedRevision")
	if revision == "" {
		t.Fatal("Flux applied revision missing")
	}
}

func TestLivePrometheusProxy(t *testing.T) {
	if os.Getenv("BOOSTSSH_KUBE_PROMETHEUS") == "" {
		t.Skip("Prometheus fixture is opt-in")
	}
	s := fixtureSession(t)
	discovery := callFixture(t, s, "prometheus", map[string]string{})
	if !bytes.Contains(discovery, []byte("prometheus-review")) {
		t.Fatal("Prometheus service not discovered")
	}
	now := time.Now().Unix()
	result := callFixture(t, s, "prometheus", map[string]string{"namespace": "boostssh-review", "service": "prometheus-review", "port": "9090", "query": "up", "start": fmt.Sprint(now - 60), "end": fmt.Sprint(now), "step": "5"})
	if !bytes.Contains(result, []byte(`"status":"success"`)) || !bytes.Contains(result, []byte(`"values"`)) {
		t.Fatal("Prometheus range query returned no series")
	}
}

func TestLiveApplyPreviewConflictAndMalformedTail(t *testing.T) {
	s := fixtureSession(t)
	name := fmt.Sprintf("review-apply-%d", time.Now().UnixNano())
	manifest := fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: boostssh-review\ndata:\n  value: initial\n", name)
	var initial []map[string]interface{}
	json.Unmarshal(callFixture(t, s, "apply", map[string]interface{}{"manifest": manifest, "dryRun": true}), &initial)
	created := callFixture(t, s, "apply", map[string]interface{}{"manifest": manifest, "expected": map[string]interface{}{initial[0]["target"].(string): map[string]interface{}{"exists": false}}})
	if bytes.Contains(created, []byte(`"error"`)) {
		t.Fatalf("Reviewed creation failed: %s", created)
	}
	t.Cleanup(func() {
		s.typed.CoreV1().ConfigMaps("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	var preview []map[string]interface{}
	json.Unmarshal(callFixture(t, s, "apply", map[string]interface{}{"manifest": strings.ReplaceAll(manifest, "initial", "changed"), "dryRun": true}), &preview)
	meta := preview[0]["before"].(map[string]interface{})["metadata"].(map[string]interface{})
	expected := map[string]interface{}{preview[0]["target"].(string): map[string]interface{}{"exists": true, "uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}}
	_, e := s.typed.CoreV1().ConfigMaps("boostssh-review").Patch(context.Background(), name, types.MergePatchType, []byte(`{"data":{"value":"another editor"}}`), metav1.PatchOptions{})
	if e != nil {
		t.Fatal(e)
	}
	result := callFixture(t, s, "apply", map[string]interface{}{"manifest": strings.ReplaceAll(manifest, "initial", "changed"), "expected": expected})
	if !bytes.Contains(result, []byte("changed after preview")) {
		t.Fatal("concurrent write accepted")
	}
	raw, _ := json.Marshal(map[string]interface{}{"manifest": strings.ReplaceAll(manifest, "initial", "invalid-tail-write") + "---\nkey: [unterminated"})
	if _, e = s.Call("malformed", "apply", raw); e == nil {
		t.Fatal("malformed tail accepted")
	}
	current, e := s.typed.CoreV1().ConfigMaps("boostssh-review").Get(context.Background(), name, metav1.GetOptions{})
	if e != nil || current.Data["value"] != "another editor" {
		t.Fatal("malformed manifest partially mutated cluster")
	}
}

func fixtureSession(t *testing.T) *Session {
	t.Helper()
	path := os.Getenv("BOOSTSSH_KUBE_FIXTURE")
	if path == "" {
		t.Skip("set BOOSTSSH_KUBE_FIXTURE for disposable-cluster tests")
	}
	config, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseKubeconfig(config)
	if err != nil {
		t.Fatal(err)
	}
	var profiles []json.RawMessage
	if err = json.Unmarshal(parsed, &profiles); err != nil || len(profiles) != 1 {
		t.Fatal("fixture must have one context")
	}
	s, err := Open(profiles[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
func callFixture(t *testing.T, s *Session, method string, args interface{}) []byte {
	t.Helper()
	raw, _ := json.Marshal(args)
	result, err := s.Call(fmt.Sprint(time.Now().UnixNano()), method, raw)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	return result
}
func readFixture(t *testing.T, stream *Stream) string {
	t.Helper()
	output, err := readFixtureResult(stream)
	if err != nil {
		t.Fatal(err)
	}
	return output
}
func readFixtureResult(stream *Stream) (string, error) {
	defer stream.Close()
	deadline := time.AfterFunc(20*time.Second, stream.Close)
	defer deadline.Stop()
	var b bytes.Buffer
	for {
		data, err := stream.Read(65536)
		b.Write(data)
		if err == io.EOF {
			break
		}
		if err != nil {
			return b.String(), err
		}
		if b.Len() > 2*1024*1024 {
			return b.String(), fmt.Errorf("unexpected unbounded stream")
		}
	}
	return b.String(), nil
}

func TestLiveClusterWorkflows(t *testing.T) {
	s := fixtureSession(t)
	discovery := callFixture(t, s, "discover", map[string]string{})
	if !bytes.Contains(discovery, []byte(`"samples"`)) {
		t.Fatal("CRD missing from discovery")
	}
	var pods struct {
		Items []struct {
			Metadata struct{ Name, UID string }
			Status   struct{ Phase string }
		}
	}
	json.Unmarshal(callFixture(t, s, "list", map[string]string{"resource": "pods", "namespace": "boostssh-review", "selector": "app=terminal-fixture"}), &pods)
	if len(pods.Items) != 1 || pods.Items[0].Status.Phase != "Running" {
		t.Fatal("fixture workload is not running")
	}
	pod := pods.Items[0]
	args := map[string]interface{}{"namespace": "boostssh-review", "pod": pod.Metadata.Name, "uid": pod.Metadata.UID, "container": "shell"}
	t.Run("cancelled-upload-preserves-destination", func(t *testing.T) {
		file := map[string]interface{}{"namespace": "boostssh-review", "pod": pod.Metadata.Name, "uid": pod.Metadata.UID, "container": "shell", "path": "/tmp/boostssh-upload-cancel", "action": "write", "data": base64.StdEncoding.EncodeToString([]byte("original"))}
		callFixture(t, s, "files", file)
		raw, _ := json.Marshal(file)
		upload, e := s.Upload(raw)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = upload.Write([]byte("incomplete replacement")); e != nil {
			t.Fatal(e)
		}
		upload.Close()
		file["action"] = "read"
		got := callFixture(t, s, "files", file)
		if !bytes.Contains(got, []byte(base64.StdEncoding.EncodeToString([]byte("original")))) {
			t.Fatal("cancelled upload changed destination")
		}
		file["action"] = "delete"
		callFixture(t, s, "files", file)
	})
	t.Run("exec", func(t *testing.T) {
		args["command"] = []string{"sh", "-c", "printf 'BoostSSH-exec-ok'"}
		raw, _ := json.Marshal(args)
		st, e := s.Exec(raw)
		if e != nil {
			t.Fatal(e)
		}
		st.SendEOF()
		if !strings.Contains(readFixture(t, st), "BoostSSH-exec-ok") {
			t.Fatal("exec output missing")
		}
	})
	t.Run("logs", func(t *testing.T) {
		raw, _ := json.Marshal(args)
		st, e := s.Logs(raw)
		if e != nil {
			t.Fatal(e)
		}
		if !strings.Contains(readFixture(t, st), "fixture shell") {
			t.Fatal("logs missing")
		}
	})
	t.Run("terminal-resize", func(t *testing.T) {
		r := map[string]interface{}{"namespace": "boostssh-review", "pod": pod.Metadata.Name, "uid": pod.Metadata.UID, "container": "shell", "tty": true, "command": []string{"sh", "-c", "i=0; while test $i -lt 10; do stty size; i=$((i+1)); sleep 0.1; done"}}
		data, _ := json.Marshal(r)
		stream, e := s.Exec(data)
		if e != nil {
			t.Fatal(e)
		}
		stream.Resize(80, 24)
		stream.Resize(91, 37)
		output := readFixture(t, stream)
		if !strings.Contains(output, "37 91") {
			t.Fatalf("Remote terminal did not receive final size: %s", output)
		}
	})
	t.Run("file-attributes-and-symlinks", func(t *testing.T) {
		path := fmt.Sprintf("/tmp/boostssh-attribute-review-%d", time.Now().UnixNano())
		request := fileRequest{Namespace: "boostssh-review", Pod: pod.Metadata.Name, UID: pod.Metadata.UID, Container: "shell", Path: path, Destination: path + "-link"}
		ctx := context.Background()
		if err := s.fileExec(ctx, request, `printf original > "$1"; chmod 640 -- "$1"; ln -s -- "$1" "$2"`, nil, io.Discard); err != nil {
			t.Fatal(err)
		}
		defer s.fileExec(ctx, request, `rm -f -- "$1" "$2"`, nil, io.Discard)
		request.Action = "write"
		request.Data = base64.StdEncoding.EncodeToString([]byte("edited"))
		callFixture(t, s, "files", request)
		var mode bytes.Buffer
		if err := s.fileExec(ctx, request, `stat -c '%a' -- "$1"`, nil, &mode); err != nil || strings.TrimSpace(mode.String()) != "640" {
			t.Fatal("Editor changed existing file mode", err)
		}
		raw, _ := json.Marshal(request)
		upload, err := s.Upload(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = upload.Write([]byte("uploaded")); err != nil {
			t.Fatal(err)
		}
		upload.SendEOF()
		readFixture(t, upload)
		mode.Reset()
		if err := s.fileExec(ctx, request, `stat -c '%a' -- "$1"`, nil, &mode); err != nil || strings.TrimSpace(mode.String()) != "640" {
			t.Fatal("Upload changed existing file mode", err)
		}
		link := request
		link.Path = request.Destination
		raw, _ = json.Marshal(link)
		if _, err = s.Call("symlink-write", "files", raw); err == nil || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatal("Editor silently replaced a symbolic link")
		}
		var original bytes.Buffer
		if err = s.fileExec(ctx, request, `test -L "$2" && cat -- "$1"`, nil, &original); err != nil || original.String() != "uploaded" {
			t.Fatalf("Rejected symlink edit changed the target: got %q, error %v", original.String(), err)
		}
	})
	t.Run("files", func(t *testing.T) {
		args["path"] = "/tmp/BoostSSH ' $ weird filename.txt"
		args["action"] = "write"
		args["data"] = base64.StdEncoding.EncodeToString([]byte("Unicode file ✓\n"))
		callFixture(t, s, "files", args)
		args["action"] = "read"
		var result map[string]string
		json.Unmarshal(callFixture(t, s, "files", args), &result)
		decoded, _ := base64.StdEncoding.DecodeString(result["data"])
		if string(decoded) != "Unicode file ✓\n" {
			t.Fatal("file roundtrip differs")
		}
		args["action"] = "delete"
		callFixture(t, s, "files", args)
	})
	t.Run("port-forward", func(t *testing.T) {
		raw, _ := json.Marshal(map[string]interface{}{"namespace": "boostssh-review", "pod": pod.Metadata.Name, "uid": pod.Metadata.UID, "remotePort": 8080, "localPort": 0})
		f, e := s.Forward(raw)
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		client := http.Client{Timeout: 10 * time.Second}
		r, e := client.Get(fmt.Sprintf("http://127.0.0.1:%d", f.Port()))
		if e != nil {
			t.Fatal(e)
		}
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		if !bytes.Contains(body, []byte("BoostSSH-forward-ok")) {
			t.Fatal("forward response differs")
		}
	})
	t.Run("apply-dry-run", func(t *testing.T) {
		result := callFixture(t, s, "apply", map[string]interface{}{"namespace": "boostssh-review", "dryRun": true, "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: boostssh-dry-run\ndata:\n  test: pass\n"})
		if bytes.Contains(result, []byte(`"error"`)) {
			t.Fatalf("dry run failed: %s", result)
		}
		if _, e := s.Call("dry-get", "get", []byte(`{"resource":"configmaps","namespace":"boostssh-review","name":"boostssh-dry-run"}`)); e == nil {
			t.Fatal("dry-run persisted an object")
		}
	})
}

func fixtureChart(t *testing.T) string {
	return fixtureChartFiles(t, map[string]string{"fixture/Chart.yaml": "apiVersion: v2\nname: fixture\nversion: 0.1.0\n", "fixture/templates/config.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {{ .Release.Name }}\ndata:\n  value: {{ .Values.value | quote }}\n"})
}

func fixtureChartFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	var b bytes.Buffer
	gz := gzip.NewWriter(&b)
	tw := tar.NewWriter(gz)
	for name, data := range files {
		if e := tw.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(data))}); e != nil {
			t.Fatal(e)
		}
		tw.Write([]byte(data))
	}
	tw.Close()
	gz.Close()
	return base64.StdEncoding.EncodeToString(b.Bytes())
}
func TestLiveHelmLifecycle(t *testing.T) {
	s := fixtureSession(t)
	name := fmt.Sprintf("boostssh-review-%d", time.Now().Unix())
	if empty := callFixture(t, s, "helm", map[string]string{"action": "list", "namespace": name}); string(empty) != "[]" {
		t.Fatalf("Empty release list must be an array, got %s", empty)
	}
	args := map[string]interface{}{"namespace": "boostssh-review", "name": name, "archive": fixtureChart(t), "values": "value: initial", "action": "install", "dryRun": true}
	callFixture(t, s, "helm", args)
	args["dryRun"] = false
	callFixture(t, s, "helm", args)
	assertConfig := func(want string) {
		object, err := s.typed.CoreV1().ConfigMaps("boostssh-review").Get(context.Background(), name, metav1.GetOptions{})
		if err != nil || object.Data["value"] != want {
			t.Fatalf("Helm cluster state differs from release state: %v", err)
		}
	}
	assertConfig("initial")
	defer func() {
		delete(args, "expectedRevision")
		delete(args, "expectedRelease")
		args["dryRun"] = false
		args["action"] = "uninstall"
		callFixture(t, s, "helm", args)
		if _, err := s.typed.CoreV1().ConfigMaps("boostssh-review").Get(context.Background(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("Uninstall left resource: %v", err)
		}
	}()
	args["action"] = "upgrade"
	args["values"] = "value: upgraded"
	args["dryRun"] = true
	preview := callFixture(t, s, "helm", args)
	if !bytes.Contains(preview, []byte(`"beforeManifest"`)) || !bytes.Contains(preview, []byte(`"reviewedRevision":1`)) {
		t.Fatal("Upgrade comparison missing")
	}
	args["dryRun"] = false
	var reviewed map[string]interface{}
	json.Unmarshal(preview, &reviewed)
	args["expectedRelease"] = reviewed["reviewedRelease"]
	args["expectedRevision"] = 999
	raw, _ := json.Marshal(args)
	if _, e := s.Call("stale-helm", "helm", raw); e == nil || !strings.Contains(e.Error(), "changed after review") {
		t.Fatal("Stale Helm revision accepted")
	}
	args["expectedRevision"] = 1
	args["expectedChartDigest"] = "changed-archive"
	raw, _ = json.Marshal(args)
	if _, e := s.Call("changed-chart", "helm", raw); e == nil || !strings.Contains(e.Error(), "Chart archive changed") {
		t.Fatal("Unreviewed chart archive accepted")
	}
	args["expectedChartDigest"] = reviewed["chartDigest"]
	callFixture(t, s, "helm", args)
	delete(args, "expectedRevision")
	delete(args, "expectedRelease")
	assertConfig("upgraded")
	args["action"] = "history"
	history := callFixture(t, s, "helm", args)
	if !bytes.Contains(history, []byte(`"version":2`)) {
		t.Fatal("upgrade revision missing")
	}
	args["action"] = "rollback"
	args["revision"] = 1
	callFixture(t, s, "helm", args)
	assertConfig("initial")
	args["action"] = "get"
	result := callFixture(t, s, "helm", args)
	if !bytes.Contains(result, []byte("initial")) {
		t.Fatal("rollback values missing")
	}
}

func TestLiveHelmExternalSources(t *testing.T) {
	if os.Getenv("BOOSTSSH_KUBE_EXTERNAL_CHARTS") != "1" {
		t.Skip("Public HTTPS/OCI fixture chart downloads are opt-in")
	}
	s := fixtureSession(t)
	for _, source := range []struct{ name, chart, repository string }{
		{"https", "podinfo", "https://stefanprodan.github.io/podinfo"},
		{"oci", "oci://ghcr.io/stefanprodan/charts/podinfo", ""},
	} {
		t.Run(source.name, func(t *testing.T) {
			preview := callFixture(t, s, "helm", map[string]interface{}{
				"action": "install", "dryRun": true, "namespace": "boostssh-review",
				"name": "boostssh-source-review", "chart": source.chart, "repository": source.repository,
				"version": "6.15.0", "cacheDirectory": t.TempDir(),
			})
			if !bytes.Contains(preview, []byte(`"chartDigest"`)) || !bytes.Contains(preview, []byte("kind: Deployment")) {
				t.Fatal("Chart source did not render a reviewable preview")
			}
		})
	}
}

func TestLiveDebugProfilesAndCleanup(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	nodes, e := s.typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 1})
	if e != nil || len(nodes.Items) == 0 {
		t.Fatal("Fixture node unavailable")
	}
	node := nodes.Items[0]
	args, _ := json.Marshal(map[string]string{"namespace": "boostssh-review", "node": node.Name, "uid": string(node.UID), "image": "busybox:1.37.0", "profile": "baseline"})
	raw, e := s.Debug("review-debug-node", args)
	if e != nil {
		t.Fatal(e)
	}
	var pod core.Pod
	if e = json.Unmarshal(raw, &pod); e != nil {
		t.Fatal(e)
	}
	uid := pod.UID
	t.Cleanup(func() {
		s.typed.CoreV1().Pods(pod.Namespace).Delete(context.Background(), pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	})
	if pod.Spec.HostPID || pod.Spec.HostNetwork || len(pod.Spec.Volumes) > 1 {
		t.Fatal("Baseline debug profile unexpectedly grants host access")
	}
	for {
		current, err := s.typed.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if current.Status.Phase == core.PodRunning {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Debug pod did not become ready")
		case <-time.After(300 * time.Millisecond):
		}
	}
	args, _ = json.Marshal(map[string]string{"namespace": pod.Namespace, "pod": pod.Name, "uid": string(pod.UID), "container": "debugger", "image": "busybox:1.37.0", "profile": "baseline"})
	raw, e = s.Debug("review-debug-ephemeral", args)
	if e != nil {
		t.Fatal(e)
	}
	var result core.Pod
	json.Unmarshal(raw, &result)
	if len(result.Spec.EphemeralContainers) != 1 || result.Spec.EphemeralContainers[0].TargetContainerName != "debugger" {
		t.Fatal("Ephemeral target not preserved")
	}
}

// A 409 guarantees rejection; this test explicitly reviews the refreshed object before
// resubmitting. The application must continue to expose conflicts instead of replaying writes.
func explicitFluxOperation(t *testing.T, s *Session, r request) {
	t.Helper()
	for attempt := 0; attempt < 4; attempt++ {
		refreshed, err := s.resource(r).Get(context.Background(), r.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if string(refreshed.GetUID()) != r.UID {
			t.Fatal("Fixture was replaced")
		}
		data, _ := json.Marshal(r)
		_, err = s.Call(fmt.Sprintf("flux-review-%d-%d", time.Now().UnixNano(), attempt), "operation", data)
		if err == nil {
			return
		}
		if !apierrors.IsConflict(err) {
			t.Fatal(err)
		}
		t.Log("Controller updated the resource concurrently; reviewing the current object before an explicit fixture retry")
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatal("Fixture remained busy after four reviewed attempts")
}
