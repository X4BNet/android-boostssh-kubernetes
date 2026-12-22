package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/metadata"
)

const summaryResponseLimit = 2 * 1024 * 1024

func metadataOnly(r request) bool {
	return r.Summary && r.Group == "" && (r.Resource == "configmaps" || r.Resource == "secrets")
}

func (s *Session) metadataResource(r request) (metadata.ResourceInterface, error) {
	client, err := metadata.NewForConfigAndClient(s.configSnapshot(), s.httpClient)
	if err != nil {
		return nil, err
	}
	return client.Resource(r.gvr()).Namespace(r.Namespace), nil
}

func (s *Session) listResources(ctx context.Context, r request) (*unstructured.UnstructuredList, error) {
	options := metav1.ListOptions{Limit: 200, Continue: r.Continue, LabelSelector: r.Selector, FieldSelector: r.FieldSelector}
	if metadataOnly(r) {
		client, err := s.metadataResource(r)
		if err != nil {
			return nil, err
		}
		part, err := client.List(ctx, options)
		if err == nil {
			list := &unstructured.UnstructuredList{Object: map[string]interface{}{"apiVersion": "v1", "kind": "List"}}
			list.SetContinue(part.Continue)
			list.SetResourceVersion(part.ResourceVersion)
			for _, item := range part.Items {
				list.Items = append(list.Items, summaryMetadata(r, &item))
			}
			return list, nil
		}
		if !apierrors.IsNotAcceptable(err) {
			return nil, err
		}
		// Older API servers may not negotiate PartialObjectMetadata.
	}
	list, err := s.resource(r).List(ctx, options)
	if err == nil && r.Summary {
		for i := range list.Items {
			list.Items[i] = resourceSummary(list.Items[i])
		}
	}
	return list, err
}

func summaryMetadata(r request, item *metav1.PartialObjectMetadata) unstructured.Unstructured {
	kind := "ConfigMap"
	if r.Resource == "secrets" {
		kind = "Secret"
	}
	result := unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": kind}}
	result.SetName(item.Name)
	result.SetNamespace(item.Namespace)
	result.SetUID(item.UID)
	result.SetResourceVersion(item.ResourceVersion)
	result.SetCreationTimestamp(item.CreationTimestamp)
	result.SetLabels(item.Labels)
	return resourceSummary(result)
}

// Explicit presentation fields keep data, annotations, managedFields, environment
// values and arbitrary CRD payloads out of list caches and navigation history.
// Detail/actions always fetch the full object before using it.
func resourceSummary(item unstructured.Unstructured) unstructured.Unstructured {
	result := unstructured.Unstructured{Object: map[string]interface{}{}}
	paths := [][]string{{"apiVersion"}, {"kind"}}
	if strings.HasPrefix(item.GetAPIVersion(), "metrics.k8s.io/") {
		for _, key := range []string{"timestamp", "window", "usage", "containers"} {
			paths = append(paths, []string{key})
		}
	}
	for _, key := range []string{"name", "namespace", "uid", "resourceVersion", "creationTimestamp", "labels"} {
		paths = append(paths, []string{"metadata", key})
	}
	for _, key := range []string{"replicas", "nodeName"} {
		paths = append(paths, []string{"spec", key})
	}
	for _, key := range []string{"phase", "readyReplicas", "numberReady", "desiredNumberScheduled"} {
		paths = append(paths, []string{"status", key})
	}
	paths = append(paths, []string{"status", "health", "status"}, []string{"status", "allocatable", "cpu"}, []string{"status", "allocatable", "memory"})
	for _, path := range paths {
		if value, found, err := unstructured.NestedFieldCopy(item.Object, path...); err == nil && found {
			_ = unstructured.SetNestedField(result.Object, value, path...)
		}
	}
	for _, key := range []string{"overhead", "resources"} {
		if _, found, _ := unstructured.NestedFieldNoCopy(item.Object, "spec", key); found {
			_ = unstructured.SetNestedMap(result.Object, map[string]interface{}{}, "spec", key)
		}
	}
	for _, key := range []string{"containers", "initContainers", "ephemeralContainers"} {
		source, found, _ := unstructured.NestedSlice(item.Object, "spec", key)
		if !found {
			continue
		}
		entries := []interface{}{}
		for _, entry := range source {
			if object, ok := entry.(map[string]interface{}); ok {
				projected := map[string]interface{}{}
				for _, path := range [][]string{{"name"}, {"resources", "requests", "cpu"}, {"resources", "requests", "memory"}, {"resources", "limits", "cpu"}, {"resources", "limits", "memory"}} {
					if value, found, _ := unstructured.NestedFieldCopy(object, path...); found {
						_ = unstructured.SetNestedField(projected, value, path...)
					}
				}
				entries = append(entries, projected)
			}
		}
		_ = unstructured.SetNestedSlice(result.Object, entries, "spec", key)
	}
	for _, key := range []string{"conditions", "containerStatuses", "initContainerStatuses", "ephemeralContainerStatuses"} {
		source, found, _ := unstructured.NestedSlice(item.Object, "status", key)
		if !found {
			continue
		}
		entries := []interface{}{}
		for _, entry := range source {
			if object, ok := entry.(map[string]interface{}); ok {
				projected := map[string]interface{}{}
				for _, path := range [][]string{{"type"}, {"status"}, {"reason"}, {"ready"}, {"restartCount"}, {"state", "waiting", "reason"}, {"state", "terminated", "reason"}, {"state", "terminated", "exitCode"}} {
					if value, found, _ := unstructured.NestedFieldCopy(object, path...); found {
						_ = unstructured.SetNestedField(projected, value, path...)
					}
				}
				entries = append(entries, projected)
			}
		}
		_ = unstructured.SetNestedSlice(result.Object, entries, "status", key)
	}
	return result
}

func (s *Session) watchResources(ctx context.Context, r request, options metav1.ListOptions) (watch.Interface, error) {
	if metadataOnly(r) {
		client, err := s.metadataResource(r)
		if err != nil {
			return nil, err
		}
		stream, err := client.Watch(ctx, options)
		if !apierrors.IsNotAcceptable(err) {
			return stream, err
		}
	}
	return s.resource(r).Watch(ctx, options)
}

func summaryEvent(r request, event watch.Event) watch.Event {
	if !r.Summary || (event.Type != watch.Added && event.Type != watch.Modified && event.Type != watch.Deleted) {
		return event
	}
	switch object := event.Object.(type) {
	case *unstructured.Unstructured:
		summary := resourceSummary(*object)
		event.Object = &summary
	case *metav1.PartialObjectMetadata:
		summary := summaryMetadata(r, object)
		event.Object = &summary
	}
	return event
}

func marshalSummary(value interface{}) ([]byte, error) {
	// Reject explicitly instead of silently losing objects or allowing an unbounded JNI copy.
	data, err := json.Marshal(value)
	if err == nil && len(data) > summaryResponseLimit {
		return nil, errors.New("Resource summaries exceed 2 MiB. Narrow the namespace or label selector")
	}
	return data, err
}
