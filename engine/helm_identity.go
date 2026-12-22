package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

type helmIdentity struct {
	Name            string `json:"name"`
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
}

func releaseIdentity(secret *core.Secret) helmIdentity {
	return helmIdentity{secret.Name, string(secret.UID), secret.ResourceVersion}
}

var errHelmChanged = errors.New("Helm release changed after review; refresh and preview again")

// Helm's storage driver otherwise sends unconditional Secret updates/deletes.
// Keep identities from the same reads that supplied the reviewed release, and
// carry them into atomic API preconditions. Never adopt an external replacement.
type helmSecrets struct {
	coreclient.SecretInterface
	ctx    context.Context
	mu     sync.Mutex
	seen   map[string]helmIdentity
	anchor string
}

func (s *helmSecrets) remember(secret *core.Secret, ownWrite bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	identity := releaseIdentity(secret)
	if s.anchor != "" && !ownWrite {
		if previous, ok := s.seen[secret.Name]; !ok || previous != identity {
			return errHelmChanged
		}
	}
	s.seen[secret.Name] = identity
	return nil
}

func (s *helmSecrets) identity(name string) (helmIdentity, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	identity, ok := s.seen[name]
	if !ok || identity.UID == "" || identity.ResourceVersion == "" {
		return helmIdentity{}, errHelmChanged
	}
	return identity, nil
}

func (s *helmSecrets) bind(name string, expected *helmIdentity) error {
	identity, err := s.identity(name)
	if err != nil {
		return err
	}
	if expected != nil && *expected != identity {
		return errHelmChanged
	}
	s.mu.Lock()
	s.anchor = name
	s.mu.Unlock()
	return s.check()
}

func (s *helmSecrets) check() error {
	s.mu.Lock()
	name := s.anchor
	s.mu.Unlock()
	if name == "" {
		return nil
	}
	current, err := s.SecretInterface.Get(s.ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("Cannot verify reviewed Helm release: %w", err)
	}
	return s.remember(current, false)
}

func (s *helmSecrets) Get(_ context.Context, name string, options metav1.GetOptions) (*core.Secret, error) {
	secret, err := s.SecretInterface.Get(s.ctx, name, options)
	if err == nil {
		err = s.remember(secret, false)
	}
	return secret, err
}

func (s *helmSecrets) List(_ context.Context, options metav1.ListOptions) (*core.SecretList, error) {
	list, err := s.SecretInterface.List(s.ctx, options)
	if err != nil {
		return nil, err
	}
	for i := range list.Items {
		if err := s.remember(&list.Items[i], false); err != nil {
			return nil, err
		}
	}
	return list, nil
}

func (s *helmSecrets) Create(_ context.Context, secret *core.Secret, options metav1.CreateOptions) (*core.Secret, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	created, err := s.SecretInterface.Create(s.ctx, secret, options)
	if err == nil {
		err = s.remember(created, true)
	}
	return created, err
}

func (s *helmSecrets) Update(_ context.Context, secret *core.Secret, options metav1.UpdateOptions) (*core.Secret, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	identity, err := s.identity(secret.Name)
	if err != nil {
		return nil, err
	}
	bound := secret.DeepCopy()
	bound.UID, bound.ResourceVersion = types.UID(identity.UID), identity.ResourceVersion
	updated, err := s.SecretInterface.Update(s.ctx, bound, options)
	if err == nil {
		err = s.remember(updated, true)
	}
	return updated, err
}

func (s *helmSecrets) Delete(_ context.Context, name string, options metav1.DeleteOptions) error {
	if err := s.check(); err != nil {
		return err
	}
	identity, err := s.identity(name)
	if err != nil {
		return err
	}
	uid := types.UID(identity.UID)
	options.Preconditions = &metav1.Preconditions{UID: &uid, ResourceVersion: &identity.ResourceVersion}
	return s.SecretInterface.Delete(s.ctx, name, options)
}

type helmGuardTransport struct {
	base  http.RoundTripper
	store *helmSecrets
}

func (t helmGuardTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		if err := t.store.check(); err != nil {
			return nil, err
		}
	}
	return t.base.RoundTrip(request)
}

func helmReviewed(release interface{}, identity helmIdentity) (map[string]interface{}, error) {
	data, err := json.Marshal(release)
	if err != nil {
		return nil, err
	}
	var result map[string]interface{}
	if err = json.Unmarshal(data, &result); err != nil {
		return nil, err
	}
	result["reviewedRelease"] = identity
	return result, nil
}
