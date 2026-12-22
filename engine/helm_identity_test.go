package kubernetes

import (
	"context"
	"errors"
	"testing"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

// Simulate replacement after the final identity GET and before the storage write.
// Kubernetes must receive preconditions so the race fails atomically.
type racedHelmSecret struct {
	coreclient.SecretInterface
	original *core.Secret
	t        *testing.T
	writes   int
}

func (f *racedHelmSecret) Get(context.Context, string, metav1.GetOptions) (*core.Secret, error) {
	return f.original.DeepCopy(), nil
}
func (f *racedHelmSecret) Update(_ context.Context, value *core.Secret, _ metav1.UpdateOptions) (*core.Secret, error) {
	f.writes++
	if value.UID != f.original.UID || value.ResourceVersion != f.original.ResourceVersion {
		f.t.Fatal("Helm storage update omitted reviewed UID/resourceVersion")
	}
	return nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, value.Name, errors.New("replaced between read and write"))
}
func (f *racedHelmSecret) Delete(_ context.Context, name string, options metav1.DeleteOptions) error {
	f.writes++
	p := options.Preconditions
	if p == nil || p.UID == nil || *p.UID != f.original.UID || p.ResourceVersion == nil || *p.ResourceVersion != f.original.ResourceVersion {
		f.t.Fatal("Helm storage delete omitted reviewed UID/resourceVersion")
	}
	return apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, name, errors.New("replaced between read and write"))
}
func TestHelmStorageUsesAtomicIdentityPreconditions(t *testing.T) {
	for _, action := range []string{"update", "delete"} {
		t.Run(action, func(t *testing.T) {
			original := &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sh.helm.release.v1.fixture.v1", UID: "original", ResourceVersion: "42"}}
			client := &racedHelmSecret{original: original, t: t}
			store := &helmSecrets{SecretInterface: client, ctx: context.Background(), seen: map[string]helmIdentity{}}
			if err := store.remember(original, false); err != nil {
				t.Fatal(err)
			}
			identity := releaseIdentity(original)
			if err := store.bind(original.Name, &identity); err != nil {
				t.Fatal(err)
			}
			var err error
			if action == "update" {
				_, err = store.Update(context.Background(), &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: original.Name}}, metav1.UpdateOptions{})
			} else {
				err = store.Delete(context.Background(), original.Name, metav1.DeleteOptions{})
			}
			if !apierrors.IsConflict(err) || client.writes != 1 {
				t.Fatalf("Concurrent replacement was not preserved: %v", err)
			}
		})
	}
}
