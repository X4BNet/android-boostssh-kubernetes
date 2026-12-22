package kubernetes

import (
	"context"
	"testing"

	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestDrainBindsEvictionToReviewedNamespaceAndUID(t *testing.T) {
	client := fake.NewClientset(&core.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "east", Name: "db", UID: "east-uid"}})
	bound := boundDrainClient(client, []core.Pod{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "east", Name: "db", UID: "east-uid"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "west", Name: "db", UID: "west-uid"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "missing", Name: "db"}},
	})
	eviction := &policy.Eviction{ObjectMeta: metav1.ObjectMeta{Name: "db"}}
	for _, ns := range []string{"missing", "absent"} {
		if err := bound.PolicyV1().Evictions(ns).Evict(context.Background(), eviction); err == nil {
			t.Fatalf("accepted unreviewed pod in %s", ns)
		}
	}
	if err := bound.CoreV1().Pods("east").Delete(context.Background(), "db", metav1.DeleteOptions{}); err == nil {
		t.Fatal("accepted direct delete")
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected requests: %v", client.Actions())
	}
	if err := bound.PolicyV1().Evictions("east").Evict(context.Background(), eviction); err != nil {
		t.Fatal(err)
	}
	if eviction.DeleteOptions != nil {
		t.Fatal("mutated caller's eviction")
	}
	if len(client.Actions()) != 1 {
		t.Fatalf("expected one request: %v", client.Actions())
	}
	action := client.Actions()[0]
	if action.GetNamespace() != "east" || action.GetSubresource() != "eviction" {
		t.Fatalf("wrong target: %v", action)
	}
	opts := action.(clienttesting.CreateAction).GetObject().(*policy.Eviction).DeleteOptions
	if opts == nil || opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != "east-uid" {
		t.Fatalf("missing reviewed UID: %+v", opts)
	}
}
