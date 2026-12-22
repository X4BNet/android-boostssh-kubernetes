package kubernetes

import (
	"context"
	"errors"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/metadata"
)

func (s *Session) deleteResource(ctx context.Context, r request) (interface{}, error) {
	if r.UID == "" || ((r.DryRun || r.ForceDelete) && r.ExpectedResourceVersion == "") {
		return nil, errors.New("Refresh the resource before deleting it")
	}
	uid := types.UID(r.UID)
	propagation := metav1.DeletePropagationBackground
	options := metav1.DeleteOptions{
		Preconditions:     &metav1.Preconditions{UID: &uid},
		PropagationPolicy: &propagation,
	}
	if r.ExpectedResourceVersion != "" {
		options.Preconditions.ResourceVersion = &r.ExpectedResourceVersion
	}
	if r.DryRun {
		options.DryRun = []string{metav1.DryRunAll}
	}
	if r.ForceDelete {
		if r.gvr().GroupVersion().String() != "v1" || r.Resource != "pods" || r.Namespace == "" {
			return nil, errors.New("Force deletion is only available for Pods")
		}
		grace := int64(0)
		options.GracePeriodSeconds = &grace
	}
	err := s.resource(r).Delete(ctx, r.Name, options)
	if r.DryRun && dryRunUnavailable(err) {
		return map[string]bool{"dryRunUnavailable": true}, nil
	}
	if err != nil {
		return nil, err
	}
	if r.DryRun {
		return map[string]string{"result": "Deletion check passed"}, nil
	}
	return map[string]string{"result": "Deletion requested"}, nil
}

func dryRunUnavailable(err error) bool {
	var status *apierrors.StatusError
	if !apierrors.IsBadRequest(err) || !errors.As(err, &status) {
		return false
	}
	message := status.Status().Message
	if message == "dryRun is not supported" {
		return true
	}
	name, matched := strings.CutPrefix(message, "admission webhook \"")
	if !matched {
		return false
	}
	name, matched = strings.CutSuffix(name, "\" does not support dry run")
	return matched && name != "" && !strings.ContainsAny(name, "\" \r\n")
}

func (s *Session) findResources(ctx context.Context, r request) (interface{}, error) {
	client, err := metadata.NewForConfigAndClient(s.configSnapshot(), s.httpClient)
	if err != nil {
		return nil, err
	}
	options := metav1.ListOptions{Limit: 100, Continue: r.Continue}
	if r.Name != "" {
		options.FieldSelector = fields.OneTermEqualSelector("metadata.name", r.Name).String()
	}
	page, err := client.Resource(r.gvr()).Namespace(r.Namespace).List(ctx, options)
	if err != nil {
		return nil, err
	}
	items := make([]map[string]string, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, map[string]string{
			"name": item.Name, "namespace": item.Namespace, "uid": string(item.UID),
		})
	}
	return map[string]interface{}{"items": items, "continue": page.Continue}, nil
}

func (s *Session) workloadPods(ctx context.Context, r request) (interface{}, error) {
	if r.UID == "" || r.Namespace == "" {
		return nil, errors.New("Refresh the workload before inspecting its Pods")
	}
	workload, err := s.resource(r).Get(ctx, r.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if string(workload.GetUID()) != r.UID {
		return nil, errors.New("Workload was replaced; refresh before opening its Pods")
	}
	selector := ""
	raw, found, err := unstructured.NestedMap(workload.Object, "spec", "selector")
	if err != nil {
		return nil, err
	}
	if found {
		var spec metav1.LabelSelector
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &spec); err != nil {
			return nil, err
		}
		labels, err := metav1.LabelSelectorAsSelector(&spec)
		if err != nil {
			return nil, err
		}
		selector = labels.String()
	}
	owners := map[types.UID]bool{workload.GetUID(): true}
	intermediate := request{}
	switch workload.GetKind() {
	case "Deployment":
		intermediate = request{Group: "apps", Version: "v1", Resource: "replicasets", Namespace: r.Namespace}
	case "CronJob":
		intermediate = request{Group: "batch", Version: "v1", Resource: "jobs", Namespace: r.Namespace}
	}
	truncated := false
	if intermediate.Resource != "" {
		children, partial, err := s.ownedWorkloadItems(ctx, intermediate, "", owners)
		if err != nil {
			return nil, err
		}
		truncated = partial
		for _, child := range children {
			owners[child.GetUID()] = true
		}
	}
	pods, partial, err := s.ownedWorkloadItems(
		ctx, request{Resource: "pods", Namespace: r.Namespace}, selector, owners)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"items": pods, "partial": truncated || partial}, nil
}

func (s *Session) ownedWorkloadItems(ctx context.Context, r request, selector string,
	owners map[types.UID]bool) ([]unstructured.Unstructured, bool, error) {
	items := []unstructured.Unstructured{}
	options := metav1.ListOptions{Limit: 100, LabelSelector: selector}
	for pageNumber := 0; pageNumber < 20; pageNumber++ {
		page, err := s.resource(r).List(ctx, options)
		if err != nil {
			return nil, false, err
		}
		for _, item := range page.Items {
			controller := metav1.GetControllerOfNoCopy(&item)
			if controller != nil && owners[controller.UID] {
				items = append(items, item)
			}
		}
		options.Continue = page.GetContinue()
		if options.Continue == "" {
			return items, false, nil
		}
	}
	return items, true, nil
}
