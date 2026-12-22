// Package kubernetes is the in-process Android Kubernetes engine. The public
// surface deliberately uses byte arrays and handles supported by gomobile.
package kubernetes

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/X4BNet/android-boostssh-kubernetes/engine/stateless"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
)

type connectionConfig struct {
	Server      string `json:"server"`
	Token       string `json:"token"`
	CA          string `json:"ca"`
	Certificate string `json:"certificate"`
	Key         string `json:"key"`
	ServerName  string `json:"serverName"`
	Insecure    bool   `json:"insecure"`
	Proxy       string `json:"proxy"`
	// DialAddress changes only the TCP route; Host, SNI and TLS verification retain
	// the original API server identity. It is used for an app-owned SSH forward.
	DialAddress string `json:"dialAddress"`
}

type Session struct {
	tunnelAddress string
	config        *rest.Config
	httpClient    *http.Client
	client        dynamic.Interface
	typed         kubernetes.Interface
	discovery     discovery.DiscoveryInterface
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	closed        bool
	operations    map[string]*operationState
	token         *atomic.Pointer[string]
	connections   *sessionConnections
}

type operationState struct {
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
}

func Open(configuration []byte) (boundResult *Session, boundError error) {
	return open(configuration, nil)
}

// OpenWithKey keeps an unlocked client key out of the JSON configuration.
// The caller owns and clears keyData after this call returns.
func OpenWithKey(configuration, keyData []byte) (boundResult *Session, boundError error) {
	return open(configuration, keyData)
}

func open(configuration, keyData []byte) (boundResult *Session, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	var c connectionConfig
	if err := json.Unmarshal(configuration, &c); err != nil {
		return nil, errors.New("Invalid cluster configuration")
	}
	u, err := url.Parse(c.Server)
	if err != nil || u.Host == "" || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("An HTTPS Kubernetes server URL is required")
	}
	var clientKey []byte
	if keyData != nil {
		clientKey = append([]byte(nil), keyData...)
	} else {
		clientKey = []byte(c.Key)
	}
	defer func() {
		if boundResult == nil {
			for i := range clientKey {
				clientKey[i] = 0
			}
		}
	}()
	cfg := &rest.Config{Host: c.Server, BearerToken: c.Token, UserAgent: "BoostSSH/Kubernetes", QPS: 15, Burst: 30,
		TLSClientConfig: rest.TLSClientConfig{CAData: []byte(c.CA), CertData: []byte(c.Certificate), KeyData: clientKey, ServerName: c.ServerName, Insecure: c.Insecure}}
	token := &atomic.Pointer[string]{}
	token.Store(&c.Token)
	cfg.BearerToken = ""
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper { return tokenTransport{token: token, base: rt} }
	if c.Insecure {
		cfg.CAData = nil
	} else if len(cfg.CAData) > 0 && !x509.NewCertPool().AppendCertsFromPEM(cfg.CAData) {
		return nil, errors.New("The cluster CA certificate must contain PEM-encoded certificates. Select the certificate-authority file or import its certificate-authority-data from kubeconfig")
	}
	cfg.Dial = (&net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	if c.Proxy != "" {
		p, e := url.Parse(c.Proxy)
		if e != nil || p.Host == "" {
			return nil, errors.New("Invalid proxy URL")
		}
		cfg.Proxy = http.ProxyURL(p)
	}
	if c.DialAddress != "" {
		if _, _, e := net.SplitHostPort(c.DialAddress); e != nil {
			return nil, errors.New("Invalid tunnel endpoint")
		}
		destination := u.Hostname()
		port := u.Port()
		if port == "" {
			port = "443"
		}
		destination = net.JoinHostPort(destination, port)
		cfg.Proxy = nil
		cfg.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if !strings.EqualFold(address, destination) {
				return nil, errors.New("Tunnel destination mismatch")
			}
			return (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, network, c.DialAddress)
		}
	}
	connections := newSessionConnections(cfg.Dial)
	cfg.Dial = connections.DialContext
	defer func() {
		if boundResult == nil {
			connections.Close()
		}
	}()
	// Redirects must not leak a token or client certificate to another authority.
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	httpClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return errors.New("Kubernetes API redirects are not followed")
	}
	dc, err := dynamic.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	kc, err := kubernetes.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	ds, err := discovery.NewDiscoveryClientForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Session{tunnelAddress: c.DialAddress, config: cfg, httpClient: httpClient, client: dc, typed: kc, discovery: ds, ctx: ctx, cancel: cancel, operations: map[string]*operationState{}, token: token, connections: connections}, nil
}

// SetToken rotates OIDC credentials without replacing live exec/forward sessions.
func (s *Session) SetToken(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.token.Store(&token)
	}
}

type tokenTransport struct {
	token *atomic.Pointer[string]
	base  http.RoundTripper
}

func (t tokenTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	copy := request.Clone(request.Context())
	copy.Header.Del("Authorization")
	if token := t.token.Load(); token != nil && *token != "" {
		copy.Header.Set("Authorization", "Bearer "+*token)
	}
	response, err := t.base.RoundTrip(copy)
	// Helpers such as Helm construct their own http.Client from rest.Config.
	// Reject redirects here as well as on our direct client, before any helper
	// can replay the credential-bearing request to a different authority.
	if err == nil && response.StatusCode >= 300 && response.StatusCode < 400 && response.Header.Get("Location") != "" {
		response.Body.Close()
		return nil, errors.New("Kubernetes API redirects are not followed")
	}
	return response, err
}

func (s *Session) Close() {
	s.cancel()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	// Drop the current bearer token as soon as the session stops accepting work.
	// Go strings and HTTP transport internals may still hold earlier copies.
	s.token.Store(nil)
	for _, operation := range s.operations {
		operation.cancel()
	}
	s.operations = map[string]*operationState{}
	s.mu.Unlock()
	if s.connections != nil {
		s.connections.Close()
	}
	s.mu.Lock()
	// The configured client key is owned by this session. Clear it before the
	// session can be reused; TLS transports may retain their own copies.
	for i := range s.config.KeyData {
		s.config.KeyData[i] = 0
	}
	s.config.KeyData = nil
	s.mu.Unlock()
}

// Client-go's CopyConfig shares byte slices. Copy the key while holding the
// session lock so Close cannot wipe it during snapshot construction.
func (s *Session) configSnapshot() *rest.Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := rest.CopyConfig(s.config)
	cfg.KeyData = append([]byte(nil), s.config.KeyData...)
	return cfg
}
func (s *Session) Cancel(id string) {
	s.mu.Lock()
	operation := s.operations[id]
	s.mu.Unlock()
	if operation != nil {
		operation.cancel()
	}
}

// Discard releases a prepared request only when the Java executor rejected it.
// It must not be used for cancellation: a queued Call still needs its tombstone.
func (s *Session) Discard(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if state := s.operations[id]; state != nil && !state.started {
		state.cancel()
		delete(s.operations, id)
	}
}

// Prepare reserves an operation before it is queued on the Android executor.
// Cancellation can therefore win before Call starts without allowing a write.
func (s *Session) Prepare(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return s.ctx.Err()
	}
	if s.operations[id] != nil {
		return errors.New("Operation ID is already in use")
	}
	ctx, cancel := context.WithCancel(s.ctx)
	s.operations[id] = &operationState{ctx: ctx, cancel: cancel}
	return nil
}
func (s *Session) operation(id string) (context.Context, func()) {
	s.mu.Lock()
	state := s.operations[id]
	if state == nil || state.started {
		if state != nil {
			state.cancel()
		}
		ctx, cancel := context.WithCancel(s.ctx)
		state = &operationState{ctx: ctx, cancel: cancel}
	}
	state.started = true
	s.operations[id] = state
	s.mu.Unlock()
	return state.ctx, func() {
		state.cancel()
		s.mu.Lock()
		if s.operations[id] == state {
			delete(s.operations, id)
		}
		s.mu.Unlock()
	}
}

type request struct {
	Summary                 bool                        `json:"summary"`
	Group                   string                      `json:"group"`
	Version                 string                      `json:"version"`
	Resource                string                      `json:"resource"`
	Namespace               string                      `json:"namespace"`
	Name                    string                      `json:"name"`
	UID                     string                      `json:"uid"`
	Selector                string                      `json:"selector"`
	FieldSelector           string                      `json:"fieldSelector"`
	Continue                string                      `json:"continue"`
	ResourceVersion         string                      `json:"resourceVersion"`
	ExpectedResourceVersion string                      `json:"expectedResourceVersion"`
	Manifest                string                      `json:"manifest"`
	Original                string                      `json:"original"`
	Patch                   json.RawMessage             `json:"patch"`
	DryRun                  bool                        `json:"dryRun"`
	ForceDelete             bool                        `json:"forceDelete"`
	Force                   bool                        `json:"force"`
	ForceTargets            map[string]bool             `json:"forceTargets"`
	Action                  string                      `json:"action"`
	Subresource             string                      `json:"subresource"`
	Replicas                int32                       `json:"replicas"`
	Revision                int                         `json:"revision"`
	TargetRevision          string                      `json:"targetRevision"`
	TimeoutSeconds          int64                       `json:"timeoutSeconds"`
	DeleteLocalData         bool                        `json:"deleteLocalData"`
	Expected                map[string]applyExpectation `json:"expected"`
}

type applyExpectation struct {
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
	Exists          bool   `json:"exists"`
}

func (r request) gvr() schema.GroupVersionResource {
	v := r.Version
	if v == "" {
		v = "v1"
	}
	return schema.GroupVersionResource{Group: r.Group, Version: v, Resource: r.Resource}
}
func (s *Session) resource(r request) dynamic.ResourceInterface {
	ri := s.client.Resource(r.gvr())
	if r.Namespace != "" {
		return ri.Namespace(r.Namespace)
	}
	return ri
}

// Call executes one explicit operation. The caller supplies an operation ID for
// cancellation. Writes are never automatically retried by this bridge.
func (s *Session) Call(id, operation string, arguments []byte) (boundResult []byte, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	ctx, done := s.operation(id)
	defer done()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	limit := 30 * time.Second
	if operation == "helm" || operation == "operation" || operation == "apply" || operation == "command" {
		limit = 10 * time.Minute
	}
	ctx, cancelDeadline := context.WithTimeout(ctx, limit)
	defer cancelDeadline()
	var r request
	if len(arguments) > 0 {
		if err := json.Unmarshal(arguments, &r); err != nil {
			return nil, err
		}
	}
	var value interface{}
	var err error
	switch operation {
	case "command":
		value, err = s.command(ctx, arguments)
	case "test":
		value, err = s.test(ctx, r.Namespace)
	case "discover":
		value, err = s.discover(ctx)
	case "list":
		value, err = s.listResources(ctx, r)
	case "findResources":
		value, err = s.findResources(ctx, r)
	case "workloadPods":
		value, err = s.workloadPods(ctx, r)
	case "get":
		value, err = s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
		if err == nil && r.UID != "" && string(value.(*unstructured.Unstructured).GetUID()) != r.UID {
			return nil, errors.New("Resource was replaced; refresh before continuing")
		}
	case "relations":
		value, err = s.relations(ctx, r)
	case "delete":
		value, err = s.deleteResource(ctx, r)
	case "patch":
		if r.UID == "" || r.ResourceVersion == "" {
			return nil, errors.New("Refresh the resource before changing it")
		}
		var patch map[string]interface{}
		if err = json.Unmarshal(r.Patch, &patch); err != nil {
			return nil, err
		}
		patch["metadata"] = map[string]interface{}{"uid": r.UID, "resourceVersion": r.ResourceVersion}
		data, _ := json.Marshal(patch)
		value, err = s.resource(r).Patch(ctx, r.Name, types.MergePatchType, data, metav1.PatchOptions{})
	case "apply":
		value, err = s.apply(ctx, r)
	case "edit":
		value, err = s.edit(ctx, r)
	case "operation":
		value, err = s.mutate(ctx, r)
	case "access":
		value, err = s.access(ctx, r)
	case "overview":
		value, err = s.overview(ctx, r)
	case "helm":
		value, err = s.helm(ctx, arguments)
	case "prometheus":
		value, err = s.prometheus(ctx, arguments)
	case "files":
		value, err = s.files(ctx, arguments)
	default:
		return nil, fmt.Errorf("Unknown Kubernetes operation %q", operation)
	}
	if err != nil {
		return nil, err
	}
	if operation == "list" && r.Summary {
		return marshalSummary(value)
	}
	return json.Marshal(value)
}

func (s *Session) test(ctx context.Context, namespace string) (interface{}, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	results := map[string]string{"network": "Not tested", "tls": "Not tested", "authentication": "Not tested", "authorization": "Not tested"}
	// Unlike ServerVersion this request inherits operation cancellation.
	data, err := s.typed.Discovery().RESTClient().Get().AbsPath("/version").Do(ctx).Raw()
	if err != nil {
		var certificateError *tls.CertificateVerificationError
		if errors.As(err, &certificateError) {
			results["network"] = "Connected"
			results["tls"] = "Failed: " + err.Error()
		} else if apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err) {
			results["network"] = "Connected"
			results["tls"] = "Established"
			results["authentication"] = "API rejected this request: " + err.Error()
		} else {
			results["network"] = "Failed: " + err.Error()
		}
		return results, nil
	}
	results["network"] = "Connected"
	results["tls"] = "Verified"
	if s.config.Insecure {
		results["tls"] = "Verification disabled for this profile"
	}
	var version struct{ GitVersion string }
	if err := json.Unmarshal(data, &version); err != nil || strings.TrimSpace(version.GitVersion) == "" {
		results["version"] = "Version unavailable"
	} else {
		results["version"] = version.GitVersion
	}
	identity, e := s.typed.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if e != nil {
		results["authentication"] = "Unable to verify identity: " + e.Error()
	} else if strings.TrimSpace(identity.Status.UserInfo.Username) == "" {
		results["authentication"] = "Unable to verify identity: the server returned no username"
	} else if identity.Status.UserInfo.Username == "system:anonymous" {
		results["authentication"] = "Anonymous: configure a token, certificate or OpenID Connect"
	} else {
		results["authentication"] = "Authenticated as " + identity.Status.UserInfo.Username
	}
	if namespace == "" {
		namespace = "default"
	}
	access, e := s.typed.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{Namespace: namespace, Verb: "list", Resource: "pods"}}}, metav1.CreateOptions{})
	if e != nil {
		results["authorization"] = "Unable to check permission: " + e.Error()
	} else if access.Status.Allowed {
		results["authorization"] = "Can list pods in " + namespace
	} else {
		results["authorization"] = "Cannot list pods in " + namespace + ". " + access.Status.Reason
	}
	return results, nil
}
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Session) discover(ctx context.Context) (interface{}, error) {
	// Partial discovery is useful when an aggregated API is unavailable.
	discoverer, err := s.scopedDiscovery(ctx)
	if err != nil {
		return nil, err
	}
	groups, lists, err := discoverer.ServerGroupsAndResources()
	if len(lists) == 0 && err != nil {
		return nil, err
	}
	resources := []map[string]interface{}{}
	preferred := map[string]string{"": "v1"}
	for _, group := range groups {
		preferred[group.Name] = group.PreferredVersion.Version
	}
	for _, list := range lists {
		gv, e := schema.ParseGroupVersion(list.GroupVersion)
		if e != nil {
			continue
		}
		for _, r := range list.APIResources {
			if strings.Contains(r.Name, "/") {
				continue
			}
			resources = append(resources, map[string]interface{}{"group": gv.Group, "version": gv.Version, "resource": r.Name, "kind": r.Kind, "namespaced": r.Namespaced, "verbs": r.Verbs, "preferred": gv.Version == preferred[gv.Group]})
		}
	}
	sort.SliceStable(resources, func(i, j int) bool {
		a, b := resources[i], resources[j]
		ak, bk := fmt.Sprint(a["group"], "/", a["resource"]), fmt.Sprint(b["group"], "/", b["resource"])
		if ak != bk {
			return ak < bk
		}
		if a["preferred"] != b["preferred"] {
			return a["preferred"].(bool)
		}
		return a["version"].(string) > b["version"].(string)
	})
	return map[string]interface{}{"resources": resources, "warning": errorText(err)}, ctx.Err()
}

func (s *Session) scopedDiscovery(ctx context.Context) (discovery.DiscoveryInterface, error) {
	cfg := s.configSnapshot()
	base := cfg.WrapTransport
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if base != nil {
			rt = base(rt)
		}
		return contextTransport{ctx: ctx, base: rt}
	}
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	client.Timeout = 30 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("Kubernetes API redirects are not followed")
	}
	return discovery.NewDiscoveryClientForConfigAndClient(cfg, client)
}

func (s *Session) apply(ctx context.Context, r request) (interface{}, error) {
	// Parse the entire document before issuing any mutation. A malformed trailing
	// document must not hide earlier writes behind a top-level parse error.
	if len(r.Manifest) > 8*1024*1024 {
		return nil, errors.New("Manifest exceeds 8 MiB")
	}
	parsed, err := ValidateManifest([]byte(r.Manifest))
	if err != nil {
		return nil, err
	}
	var documents []map[string]interface{}
	if err = json.Unmarshal(parsed, &documents); err != nil {
		return nil, err
	}
	if len(documents) > 256 {
		return nil, errors.New("Apply at most 256 resources at a time")
	}
	discoverer, err := s.scopedDiscovery(ctx)
	if err != nil {
		return nil, err
	}
	groups, err := restmapper.GetAPIGroupResources(discoverer)
	if err != nil {
		return nil, err
	}
	mapper := restmapper.NewDiscoveryRESTMapper(groups)
	results := []map[string]interface{}{}
	for _, document := range documents {
		obj := unstructured.Unstructured{Object: document}
		result := map[string]interface{}{"name": obj.GetName(), "kind": obj.GetKind(), "namespace": obj.GetNamespace()}
		mapping, e := mapper.RESTMapping(obj.GroupVersionKind().GroupKind(), obj.GetAPIVersion()[strings.LastIndex(obj.GetAPIVersion(), "/")+1:])
		if e == nil {
			if obj.GetName() == "" {
				e = errors.New("metadata.name is required for apply")
			} else {
				if mapping.Scope.Name() == "namespace" && obj.GetNamespace() == "" {
					ns := r.Namespace
					if ns == "" {
						ns = "default"
					}
					obj.SetNamespace(ns)
				}
				ri := s.client.Resource(mapping.Resource)
				var client dynamic.ResourceInterface = ri
				if mapping.Scope.Name() == "namespace" {
					client = ri.Namespace(obj.GetNamespace())
				}
				result["namespace"] = obj.GetNamespace()
				target := mapping.Resource.String() + "/" + obj.GetNamespace() + "/" + obj.GetName()
				result["target"] = target
				reference := map[string]interface{}{"group": mapping.Resource.Group, "version": mapping.Resource.Version, "resource": mapping.Resource.Resource, "namespace": obj.GetNamespace(), "name": obj.GetName()}
				result["reference"] = reference
				before, getError := client.Get(ctx, obj.GetName(), metav1.GetOptions{})
				if getError == nil {
					reference["uid"] = string(before.GetUID())
				}
				createOnly := false
				force := r.ForceTargets[target]
				if r.DryRun {
					if getError == nil {
						result["before"] = before.Object
					} else if !apierrors.IsNotFound(getError) {
						result["comparisonUnavailable"] = getError.Error()
					}
				}
				if expected, ok := r.Expected[target]; ok {
					if expected.Exists {
						if getError != nil || string(before.GetUID()) != expected.UID || before.GetResourceVersion() != expected.ResourceVersion {
							reference["uid"] = expected.UID
							result["error"] = "Resource changed after preview; refresh and preview again"
							result["stale"] = true
							results = append(results, result)
							continue
						}
						obj.SetUID(types.UID(expected.UID))
						obj.SetResourceVersion(expected.ResourceVersion)
					} else if !apierrors.IsNotFound(getError) {
						result["error"] = "Resource now exists or cannot be checked; preview again"
						result["stale"] = true
						results = append(results, result)
						continue
					} else if !r.DryRun {
						createOnly = true
					}
				} else if force {
					result["error"] = "Review the conflicting resource before overriding field ownership"
					results = append(results, result)
					continue
				}
				delete(obj.Object, "status")
				unstructured.RemoveNestedField(obj.Object, "metadata", "managedFields")
				options := metav1.PatchOptions{FieldManager: "boostssh", Force: &force}
				if r.DryRun {
					options.DryRun = []string{metav1.DryRunAll}
				}
				body, _ := json.Marshal(obj.Object)
				var applied *unstructured.Unstructured
				if createOnly {
					// SSA is an upsert, so a missing-object GET alone cannot protect a
					// reviewed creation. Reserve it atomically with Create, then establish
					// apply ownership using the returned UID/version. Never patch after a
					// failed or uncertain Create, or retry a conflicted apply automatically.
					var created *unstructured.Unstructured
					created, e = client.Create(ctx, &obj, metav1.CreateOptions{FieldManager: "boostssh"})
					if e == nil {
						reference["uid"] = string(created.GetUID())
						obj.SetUID(created.GetUID())
						obj.SetResourceVersion(created.GetResourceVersion())
						body, _ = json.Marshal(obj.Object)
						applied, e = client.Patch(ctx, obj.GetName(), types.ApplyPatchType, body, options)
						if e != nil {
							result["outcome"] = "Created, but apply ownership could not be completed; refresh and preview again"
							result["createdUid"] = string(created.GetUID())
						}
					}
				} else {
					applied, e = client.Patch(ctx, obj.GetName(), types.ApplyPatchType, body, options)
				}
				if e == nil {
					result["object"] = applied.Object
					if !r.DryRun {
						reference["uid"] = string(applied.GetUID())
					}
				}
			}
		}
		if e != nil {
			result["error"] = e.Error()
			var status *apierrors.StatusError
			if apierrors.IsConflict(e) && errors.As(e, &status) && status.ErrStatus.Details != nil {
				var conflicts []metav1.StatusCause
				for _, cause := range status.ErrStatus.Details.Causes {
					if cause.Type == metav1.CauseTypeFieldManagerConflict {
						conflicts = append(conflicts, cause)
					}
				}
				if len(conflicts) > 0 {
					result["ownershipConflicts"] = conflicts
				}
			}
			if ctx.Err() != nil {
				result["outcome"] = "Unknown; refresh this resource before retrying"
			}
		} else {
			result["result"] = "Applied"
		}
		results = append(results, result)
	}
	if len(results) == 0 {
		return nil, errors.New("The manifest contains no resources")
	}
	return results, nil
}

func ValidateManifest(data []byte) ([]byte, error) { return stateless.ValidateManifest(data) }
func ParseKubeconfig(data []byte) ([]byte, error)  { return stateless.ParseKubeconfig(data) }
