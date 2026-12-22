package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	apps "k8s.io/api/apps/v1"
	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"testing"
	"time"
)

func TestLiveWorkloadControlsAndCronJob(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	// A confirmed 409 made no write. This simulates the user refreshing and trying
	// again after controller status updates; unknown failures are never replayed.
	run := func(r request) []byte {
		t.Helper()
		raw, _ := json.Marshal(r)
		for attempt := 0; attempt < 5; attempt++ {
			result, err := s.Call(fmt.Sprintf("workload-%d", time.Now().UnixNano()), "operation", raw)
			if err == nil {
				return result
			}
			if !apierrors.IsConflict(err) {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatal("Workload remained conflicted after explicit refresh attempts")
		return nil
	}

	name := fmt.Sprintf("boostssh-operations-%d", time.Now().UnixNano())
	one, zero, suspended := int32(1), int32(0), true
	template := core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}}, Spec: core.PodSpec{Containers: []core.Container{{Name: "fixture", Image: "busybox:1.37.0", Command: []string{"sh", "-c", "sleep 3600"}, Resources: core.ResourceRequirements{Requests: core.ResourceList{core.ResourceMemory: resource.MustParse("8Mi")}, Limits: core.ResourceList{core.ResourceMemory: resource.MustParse("32Mi")}}}}}}
	deployments := s.typed.AppsV1().Deployments("boostssh-review")
	object, err := deployments.Create(ctx, &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: apps.DeploymentSpec{Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}}, Template: template}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { deployments.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	waitReady := func(want int32) {
		t.Helper()
		for {
			current, e := deployments.Get(ctx, name, metav1.GetOptions{})
			if e != nil {
				t.Fatal(e)
			}
			if current.Status.ObservedGeneration >= current.Generation && current.Status.ReadyReplicas == want && current.Status.UpdatedReplicas == want {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal("Workload did not reach requested replica count")
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	waitReady(one)
	r := request{Group: "apps", Version: "v1", Resource: "deployments", Namespace: "boostssh-review", Name: name, UID: string(object.UID), Action: "scale", Replicas: zero}
	run(r)
	waitReady(zero)
	r.Replicas = one
	run(r)
	waitReady(one)
	r.Action = "pause"
	run(r)
	current, _ := deployments.Get(ctx, name, metav1.GetOptions{})
	if current == nil || !current.Spec.Paused {
		t.Fatal("Deployment pause did not persist")
	}
	r.Action = "resume"
	run(r)
	r.Action = "restart"
	run(r)
	waitReady(one)
	current, _ = deployments.Get(ctx, name, metav1.GetOptions{})
	if current == nil || current.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] == "" {
		t.Fatal("Restart did not alter the workload template")
	}
	r.Action = "rollback"
	r.Revision = 1
	run(r)
	waitReady(one)
	current, _ = deployments.Get(ctx, name, metav1.GetOptions{})
	if current == nil || current.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] != "" {
		t.Fatal("Rollback did not restore the original template")
	}

	template.Spec.RestartPolicy = core.RestartPolicyNever
	template.Spec.Containers[0].Command = []string{"sh", "-c", "echo manual-job"}
	cronjobs := s.typed.BatchV1().CronJobs("boostssh-review")
	cron, err := cronjobs.Create(ctx, &batch.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: batch.CronJobSpec{Schedule: "0 0 1 1 *", Suspend: &suspended, JobTemplate: batch.JobTemplateSpec{Spec: batch.JobSpec{Template: template}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cronjobs.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	r = request{Group: "batch", Version: "v1", Resource: "cronjobs", Namespace: "boostssh-review", Name: name, UID: string(cron.UID), Action: "unsuspend"}
	run(r)
	cron, _ = cronjobs.Get(ctx, name, metav1.GetOptions{})
	if cron == nil || cron.Spec.Suspend == nil || *cron.Spec.Suspend {
		t.Fatal("CronJob resume did not persist")
	}
	r.Action = "suspend"
	run(r)
	r.Action = "trigger"
	var job batch.Job
	if err = json.Unmarshal(run(r), &job); err != nil {
		t.Fatal(err)
	}
	if job.UID == "" || job.Namespace != "boostssh-review" {
		t.Fatal("Manual job identity missing")
	}
	t.Cleanup(func() {
		propagation := metav1.DeletePropagationBackground
		s.typed.BatchV1().Jobs(job.Namespace).Delete(context.Background(), job.Name, metav1.DeleteOptions{PropagationPolicy: &propagation})
	})
}
