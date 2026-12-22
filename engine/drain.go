package kubernetes

import (
	"context"
	"errors"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	policyclient "k8s.io/client-go/kubernetes/typed/policy/v1"
)

// Keep upstream drain filtering/PDB retries, while binding every eviction to the
// pod that was listed. Never fall back to direct deletion when eviction is absent.
type drainClient struct {
	kubernetes.Interface
	identities map[string]types.UID
}

func (c drainClient) CoreV1() coreclient.CoreV1Interface {
	return drainCore{CoreV1Interface: c.Interface.CoreV1()}
}
func (c drainClient) PolicyV1() policyclient.PolicyV1Interface {
	return drainPolicy{PolicyV1Interface: c.Interface.PolicyV1(), identities: c.identities}
}

type drainCore struct{ coreclient.CoreV1Interface }

func (c drainCore) Pods(namespace string) coreclient.PodInterface {
	return drainPods{c.CoreV1Interface.Pods(namespace)}
}

type drainPods struct{ coreclient.PodInterface }

func (c drainPods) Delete(context.Context, string, metav1.DeleteOptions) error {
	return errors.New("Drain requires the eviction API; direct pod deletion is disabled")
}

type drainPolicy struct {
	policyclient.PolicyV1Interface
	identities map[string]types.UID
}

func (c drainPolicy) Evictions(namespace string) policyclient.EvictionInterface {
	return drainEvictions{c.PolicyV1Interface.Evictions(namespace), namespace, c.identities}
}

type drainEvictions struct {
	policyclient.EvictionInterface
	namespace  string
	identities map[string]types.UID
}

func (c drainEvictions) Evict(ctx context.Context, eviction *policy.Eviction) error {
	uid, ok := c.identities[c.namespace+"/"+eviction.Name]
	if !ok || uid == "" {
		return errors.New("Pod identity is unavailable; review the drain again")
	}
	bound := eviction.DeepCopy()
	if bound.DeleteOptions == nil {
		bound.DeleteOptions = &metav1.DeleteOptions{}
	}
	bound.DeleteOptions.Preconditions = &metav1.Preconditions{UID: &uid}
	return c.EvictionInterface.Evict(ctx, bound)
}
func boundDrainClient(client kubernetes.Interface, pods []core.Pod) kubernetes.Interface {
	identities := map[string]types.UID{}
	for _, pod := range pods {
		identities[pod.Namespace+"/"+pod.Name] = pod.UID
	}
	return drainClient{client, identities}
}
