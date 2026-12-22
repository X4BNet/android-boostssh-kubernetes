package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	authorization "k8s.io/api/authorization/v1"
	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	debugprofiles "k8s.io/kubectl/pkg/cmd/debug"
	"k8s.io/kubectl/pkg/drain"
)

func (s *Session) access(ctx context.Context, r request) (interface{}, error) {
	return s.typed.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorization.SelfSubjectAccessReview{Spec: authorization.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorization.ResourceAttributes{Namespace: r.Namespace, Verb: r.Action, Group: r.Group, Version: r.Version, Resource: r.Resource, Subresource: r.Subresource, Name: r.Name}}}, metav1.CreateOptions{})
}

func (s *Session) mutate(ctx context.Context, r request) (interface{}, error) {
	object, err := s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if r.UID == "" || string(object.GetUID()) != r.UID {
		return nil, errors.New("Resource identity changed; refresh before continuing")
	}
	if r.ResourceVersion != "" && object.GetResourceVersion() != r.ResourceVersion {
		return nil, errors.New("Resource changed; refresh and review the operation")
	}
	patch := map[string]interface{}{"metadata": map[string]interface{}{"resourceVersion": object.GetResourceVersion(), "uid": object.GetUID()}}
	switch r.Action {
	case "scale":
		if r.Replicas < 0 {
			return nil, errors.New("Replicas cannot be negative")
		}
		patch["spec"] = map[string]interface{}{"replicas": r.Replicas}
	case "restart":
		patch["spec"] = map[string]interface{}{"template": map[string]interface{}{"metadata": map[string]interface{}{"annotations": map[string]string{"kubectl.kubernetes.io/restartedAt": time.Now().UTC().Format(time.RFC3339)}}}}
	case "pause", "resume":
		patch["spec"] = map[string]interface{}{"paused": r.Action == "pause"}
	case "suspend", "unsuspend":
		patch["spec"] = map[string]interface{}{"suspend": r.Action == "suspend"}
	case "cordon", "uncordon":
		patch["spec"] = map[string]interface{}{"unschedulable": r.Action == "cordon"}
	case "trigger":
		var cj batch.CronJob
		if e := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &cj); e != nil {
			return nil, e
		}
		metadata := metav1.ObjectMeta{GenerateName: r.Name + "-manual-", Namespace: r.Namespace, Labels: cj.Spec.JobTemplate.Labels, Annotations: cj.Spec.JobTemplate.DeepCopy().Annotations}
		if metadata.Annotations == nil {
			metadata.Annotations = map[string]string{}
		}
		metadata.Annotations["cronjob.kubernetes.io/instantiate"] = "manual"
		return s.typed.BatchV1().Jobs(r.Namespace).Create(ctx, &batch.Job{ObjectMeta: metadata, Spec: cj.Spec.JobTemplate.Spec}, metav1.CreateOptions{})
	case "drain":
		if r.Resource != "nodes" {
			return nil, errors.New("Drain requires a node")
		}
		timeout := time.Duration(r.TimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = 10 * time.Minute
		}
		evictionVersion, evictionError := drain.CheckEvictionSupport(s.typed)
		if evictionError != nil {
			return nil, evictionError
		}
		if evictionVersion.String() != "policy/v1" {
			return nil, errors.New("Drain requires the stable policy/v1 eviction API")
		}
		patch["spec"] = map[string]interface{}{"unschedulable": true}
		body, _ := json.Marshal(patch)
		if _, e := s.resource(r).Patch(ctx, r.Name, types.MergePatchType, body, metav1.PatchOptions{}); e != nil {
			return nil, e
		}
		helper := &drain.Helper{Ctx: ctx, Client: s.typed, Force: r.Force, GracePeriodSeconds: -1, IgnoreAllDaemonSets: true, DeleteEmptyDirData: r.DeleteLocalData, Timeout: timeout, Out: io.Discard, ErrOut: io.Discard}
		pods, errs := helper.GetPodsForDeletion(r.Name)
		if len(errs) > 0 {
			return nil, utilerrors.NewAggregate(errs)
		}
		helper.Client = boundDrainClient(s.typed, pods.Pods())
		e := helper.DeleteOrEvictPods(pods.Pods())
		return map[string]string{"result": "Node drained; node remains cordoned"}, e
	case "sync":
		sync := map[string]interface{}{}
		if r.TargetRevision != "" {
			sync["revision"] = r.TargetRevision
		}
		patch["operation"] = map[string]interface{}{"initiatedBy": map[string]string{"username": "BoostSSH"}, "sync": sync}
	case "refresh", "hardRefresh":
		mode := "normal"
		if r.Action == "hardRefresh" {
			mode = "hard"
		}
		patch["metadata"].(map[string]interface{})["annotations"] = map[string]string{"argocd.argoproj.io/refresh": mode}
	case "reconcile":
		patch["metadata"].(map[string]interface{})["annotations"] = map[string]string{"reconcile.fluxcd.io/requestedAt": time.Now().UTC().Format(time.RFC3339Nano)}
	case "rollback":
		return s.rollbackDeployment(ctx, r, object)
	default:
		return nil, fmt.Errorf("Unsupported action %s", r.Action)
	}
	data, _ := json.Marshal(patch)
	return s.resource(r).Patch(ctx, r.Name, types.MergePatchType, data, metav1.PatchOptions{})
}

func (s *Session) rollbackDeployment(ctx context.Context, r request, object *unstructured.Unstructured) (interface{}, error) {
	if r.Group != "apps" || r.Resource != "deployments" {
		return nil, errors.New("Rollout rollback is supported for Deployments")
	}
	sets, e := s.typed.AppsV1().ReplicaSets(r.Namespace).List(ctx, metav1.ListOptions{})
	if e != nil {
		return nil, e
	}
	for _, set := range sets.Items {
		owned := false
		for _, owner := range set.OwnerReferences {
			if owner.UID == object.GetUID() {
				owned = true
			}
		}
		if owned && set.Annotations["deployment.kubernetes.io/revision"] == fmt.Sprint(r.Revision) {
			template := set.Spec.Template.DeepCopy()
			delete(template.Labels, "pod-template-hash")
			// A merge patch would keep template annotations/fields absent from the
			// old revision. Replace the complete template, guarded by identity/version.
			data, _ := json.Marshal([]map[string]interface{}{
				{"op": "test", "path": "/metadata/uid", "value": object.GetUID()},
				{"op": "test", "path": "/metadata/resourceVersion", "value": object.GetResourceVersion()},
				{"op": "replace", "path": "/spec/template", "value": template},
			})
			return s.resource(r).Patch(ctx, r.Name, types.JSONPatchType, data, metav1.PatchOptions{})
		}
	}
	return nil, errors.New("Requested rollout revision is unavailable")
}

// Debug creates only on an explicit request. Ephemeral containers cannot be
// removed from an existing pod; node-debug pods are labelled for safe cleanup.
func (s *Session) Debug(id string, arguments []byte) (boundResult []byte, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	ctx, done := s.operation(id)
	defer done()
	ctx, cancelDeadline := context.WithTimeout(ctx, 30*time.Second)
	defer cancelDeadline()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var r struct{ Namespace, Pod, Node, UID, Image, Profile, Container string }
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	if r.Image == "" {
		return nil, errors.New("A debug image is required")
	}
	if r.Profile == "" {
		r.Profile = "general"
	}
	profile, e := debugprofiles.NewProfileApplier(r.Profile, debugprofiles.KeepFlags{})
	if e != nil {
		return nil, e
	}
	name := fmt.Sprintf("boostssh-debug-%d", time.Now().UnixNano())
	if r.Node != "" {
		node, e := s.typed.CoreV1().Nodes().Get(ctx, r.Node, metav1.GetOptions{})
		if e != nil {
			return nil, e
		}
		if string(node.UID) != r.UID {
			return nil, errors.New("Node identity changed")
		}
		pod := &core.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "boostssh-debug-", Namespace: r.Namespace, Labels: map[string]string{"app.kubernetes.io/managed-by": "boostssh"}}, Spec: core.PodSpec{NodeName: r.Node, RestartPolicy: core.RestartPolicyNever, Containers: []core.Container{{Name: "debugger", Image: r.Image, Command: []string{"sh"}, Stdin: true, TTY: true}}}}
		if e = profile.Apply(pod, "debugger", node); e != nil {
			return nil, e
		}
		value, e := s.typed.CoreV1().Pods(r.Namespace).Create(ctx, pod, metav1.CreateOptions{})
		if e != nil {
			return nil, e
		}
		return json.Marshal(value)
	}
	pod, e := s.typed.CoreV1().Pods(r.Namespace).Get(ctx, r.Pod, metav1.GetOptions{})
	if e != nil {
		return nil, e
	}
	if string(pod.UID) != r.UID {
		return nil, errors.New("Pod identity changed")
	}
	if r.Container != "" {
		found := false
		for _, container := range pod.Spec.Containers {
			if container.Name == r.Container {
				found = true
			}
		}
		if !found {
			return nil, errors.New("Target container no longer exists")
		}
	}
	pod.Spec.EphemeralContainers = append(pod.Spec.EphemeralContainers, core.EphemeralContainer{EphemeralContainerCommon: core.EphemeralContainerCommon{Name: name, Image: r.Image, Command: []string{"sh"}, Stdin: true, TTY: true}, TargetContainerName: r.Container})
	if e = profile.Apply(pod, name, pod); e != nil {
		return nil, e
	}
	value, e := s.typed.CoreV1().Pods(r.Namespace).UpdateEphemeralContainers(ctx, r.Pod, pod, metav1.UpdateOptions{})
	if e != nil {
		return nil, e
	}
	return json.Marshal(value)
}

func (s *Session) prometheus(ctx context.Context, data []byte) (interface{}, error) {
	var r struct{ Namespace, Service, Port, Query, Start, End, Step, URL, Token string }
	if e := json.Unmarshal(data, &r); e != nil {
		return nil, e
	}
	if r.Service == "" && r.URL == "" {
		var services *core.ServiceList
		candidates := []core.Service{}
		continueToken := ""
		for {
			page, e := s.typed.CoreV1().Services("").List(ctx, metav1.ListOptions{Limit: 200, Continue: continueToken})
			if e != nil {
				return nil, e
			}
			if services == nil {
				services = page
			}
			for _, service := range page.Items {
				if strings.Contains(strings.ToLower(service.Name), "prometheus") || service.Labels["app.kubernetes.io/name"] == "prometheus" || service.Labels["app"] == "prometheus" {
					candidates = append(candidates, service)
				}
			}
			continueToken = page.Continue
			if continueToken == "" {
				break
			}
		}
		services.Items = candidates
		services.Continue = ""
		return services, nil
	}
	endpoint := "query"
	params := map[string]string{"query": r.Query}
	if r.Start != "" {
		endpoint = "query_range"
		params["start"] = r.Start
		params["end"] = r.End
		params["step"] = r.Step
	}
	var body io.ReadCloser
	var e error
	if r.URL != "" {
		base, parseError := url.Parse(r.URL)
		if parseError != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
			return nil, errors.New("Use an HTTPS Prometheus URL without embedded credentials")
		}
		base.Path = strings.TrimRight(base.Path, "/") + "/api/v1/" + endpoint
		query := base.Query()
		for k, v := range params {
			query.Set(k, v)
		}
		base.RawQuery = query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
		if err != nil {
			return nil, err
		}
		if r.Token != "" {
			req.Header.Set("Authorization", "Bearer "+r.Token)
		}
		client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("Prometheus redirects are not followed") }}
		response, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body = response.Body
		if response.StatusCode != 200 {
			body.Close()
			return nil, fmt.Errorf("Prometheus returned HTTP %d", response.StatusCode)
		}
	} else {
		req := s.typed.CoreV1().RESTClient().Get().Namespace(r.Namespace).Resource("services").Name(r.Service + ":" + r.Port).SubResource("proxy").Suffix("api/v1/" + endpoint)
		for k, v := range params {
			req.Param(k, v)
		}
		body, e = req.Stream(ctx)
		if e != nil {
			var status apierrors.APIStatus
			if errors.As(e, &status) {
				return nil, fmt.Errorf("Prometheus proxy returned HTTP %d", status.Status().Code)
			}
			return nil, e
		}
	}
	defer body.Close()
	raw, e := io.ReadAll(io.LimitReader(body, 8*1024*1024+1))
	if e != nil {
		return nil, e
	}
	if len(raw) > 8*1024*1024 {
		return nil, errors.New("Metrics response exceeds 8 MiB; use a shorter range or narrower query")
	}
	var result map[string]interface{}
	if e = json.Unmarshal(raw, &result); e != nil {
		return nil, e
	}
	if result["status"] != "success" {
		// Do not turn a failed query into an empty chart or echo query text/tokens.
		return nil, errors.New("Prometheus query failed; check the query and server availability")
	}
	if _, ok := result["data"].(map[string]interface{}); !ok {
		return nil, errors.New("Prometheus returned an invalid query response")
	}
	return result, nil
}

var _ = schema.GroupVersionResource{}
