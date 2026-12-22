package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestLiveDrainRunningWorkloadAfterBudgetRecovery(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	nodes, err := s.typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: "boostssh.test/role=drain-worker"})
	if err != nil || len(nodes.Items) != 1 {
		t.Fatalf("Required disposable drain worker unavailable: %v", err)
	}
	node := nodes.Items[0]
	name := fmt.Sprintf("boostssh-real-drain-%d", time.Now().UnixNano())
	ns := "boostssh-review"
	one := int32(1)
	zero := int64(0)
	deployments := s.typed.AppsV1().Deployments(ns)
	budgets := s.typed.PolicyV1().PodDisruptionBudgets(ns)
	_, err = deployments.Create(ctx, &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: apps.DeploymentSpec{Replicas: &one,
		Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"drain-case": name}},
		Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"drain-case": name}}, Spec: core.PodSpec{
			NodeSelector: map[string]string{"kubernetes.io/hostname": node.Name}, TerminationGracePeriodSeconds: &zero,
			Tolerations: []core.Toleration{{Key: "boostssh.test/drain", Operator: core.TolerationOpEqual, Value: "true", Effect: core.TaintEffectNoSchedule}},
			Containers:  []core.Container{{Name: "fixture", Image: "busybox:1.37.0", Command: []string{"sleep", "600"}}},
		}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		propagation := metav1.DeletePropagationBackground
		deployments.Delete(context.Background(), name, metav1.DeleteOptions{PropagationPolicy: &propagation})
		budgets.Delete(context.Background(), name, metav1.DeleteOptions{})
		patch := []byte(`{"spec":{"unschedulable":false}}`)
		s.typed.CoreV1().Nodes().Patch(context.Background(), node.Name, "application/merge-patch+json", patch, metav1.PatchOptions{})
	})
	minimum := intstr.FromInt32(1)
	_, err = budgets.Create(ctx, &policy.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: policy.PodDisruptionBudgetSpec{MinAvailable: &minimum, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"drain-case": name}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var running core.Pod
	for {
		pods, err := s.typed.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: "drain-case=" + name})
		if err != nil {
			t.Fatal(err)
		}
		budget, err := budgets.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(pods.Items) == 1 && pods.Items[0].Status.Phase == core.PodRunning && budget.Status.CurrentHealthy == 1 && budget.Status.DisruptionsAllowed == 0 {
			running = pods.Items[0]
			break
		}
		if ctx.Err() != nil {
			t.Fatal("Workload did not become ready", ctx.Err())
		}
		time.Sleep(200 * time.Millisecond)
	}
	request := map[string]any{"resource": "nodes", "name": node.Name, "uid": string(node.UID), "action": "drain", "timeoutSeconds": 2}
	raw, _ := json.Marshal(request)
	for attempt := 0; attempt < 5; attempt++ {
		_, err = s.Call(fmt.Sprintf("blocked-running-drain-%d", attempt), "operation", raw)
		if !apierrors.IsConflict(err) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err == nil {
		t.Fatal("Drain bypassed a running workload's PDB")
	}
	blockedNode, getErr := s.typed.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if getErr != nil || !blockedNode.Spec.Unschedulable {
		t.Fatal("Drain never reached the eviction stage", err, getErr)
	}
	current, err := s.typed.CoreV1().Pods(ns).Get(ctx, running.Name, metav1.GetOptions{})
	if err != nil || current.DeletionTimestamp != nil {
		t.Fatal("Blocked eviction removed the running pod", err)
	}
	budget, err := budgets.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	minimum = intstr.FromInt32(0)
	budget.Spec.MinAvailable = &minimum
	if _, err = budgets.Update(ctx, budget, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	for {
		budget, err = budgets.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if budget.Status.ObservedGeneration == budget.Generation && budget.Status.DisruptionsAllowed > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
	}
	request["timeoutSeconds"] = 60
	callFixture(t, s, "operation", request)
	if _, err = s.typed.CoreV1().Pods(ns).Get(ctx, running.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("Successful drain did not evict original pod", err)
	}
	currentNode, err := s.typed.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil || !currentNode.Spec.Unschedulable {
		t.Fatal("Drained node must remain cordoned", err)
	}
	request["action"] = "uncordon"
	callFixture(t, s, "operation", request)
	currentNode, err = s.typed.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil || currentNode.Spec.Unschedulable {
		t.Fatal("Explicit uncordon did not persist", err)
	}
}
