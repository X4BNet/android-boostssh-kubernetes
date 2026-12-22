package kubernetes

import (
	"context"
	"errors"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// An optional resource key permits independently cancellable dashboard sections.
// The empty key retains the original aggregate interface for existing callers.
func (s *Session) overview(ctx context.Context, r request) (interface{}, error) {
	result := map[string]interface{}{}
	for _, kind := range []struct{ key, group, version, resource string }{
		{"pods", "", "v1", "pods"}, {"deployments", "apps", "v1", "deployments"},
		{"statefulsets", "apps", "v1", "statefulsets"}, {"daemonsets", "apps", "v1", "daemonsets"},
		{"nodes", "", "v1", "nodes"}, {"namespaces", "", "v1", "namespaces"},
		{"events", "", "v1", "events"}, {"nodeMetrics", "metrics.k8s.io", "v1beta1", "nodes"},
		{"podMetrics", "metrics.k8s.io", "v1beta1", "pods"},
	} {
		if r.Resource != "" && r.Resource != kind.key {
			continue
		}
		ns := r.Namespace
		if kind.key == "nodes" || kind.key == "namespaces" || kind.key == "nodeMetrics" {
			ns = ""
		}
		selector := ""
		if kind.key == "events" {
			selector = "type=Warning"
		}
		collection := &unstructured.UnstructuredList{}
		complete, token, reason := false, "", ""
		var listError error
		for page := 0; page < 50; page++ {
			part, err := s.resource(request{Group: kind.group, Version: kind.version, Resource: kind.resource, Namespace: ns}).List(ctx, metav1.ListOptions{Limit: 200, Continue: token, FieldSelector: selector})
			if err != nil {
				listError = err
				break
			}
			for _, item := range part.Items {
				collection.Items = append(collection.Items, overviewObject(kind.key, item))
			}
			token = part.GetContinue()
			if token == "" {
				complete = true
				break
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if listError != nil {
			switch {
			case apierrors.IsForbidden(listError):
				reason = "Access denied"
			case apierrors.IsUnauthorized(listError):
				reason = "Sign-in required"
			case apierrors.IsNotFound(listError):
				reason = "API unavailable"
			case apierrors.IsResourceExpired(listError):
				reason = "List expired; refresh required"
			case apierrors.IsServiceUnavailable(listError):
				reason = "Service unavailable"
			default:
				reason = "Unable to load; check connection"
			}
			if len(collection.Items) == 0 {
				result[kind.key] = map[string]string{"unavailable": reason}
				continue
			}
		}
		now := time.Now().UTC()
		if !complete && reason == "" {
			reason = "Dashboard limit reached"
		}
		if kind.key == "events" {
			filtered := collection.Items[:0]
			for _, event := range collection.Items {
				if event.GetKind() == "" {
					event.SetKind("Event")
				}
				if event.Object["type"] == "Warning" && !overviewEventTime(event).Before(now.Add(-time.Hour)) {
					filtered = append(filtered, event)
				}
			}
			collection.Items = filtered
			sort.SliceStable(collection.Items, func(i, j int) bool {
				return overviewEventTime(collection.Items[i]).After(overviewEventTime(collection.Items[j]))
			})
		}
		collection.SetAPIVersion("v1")
		collection.SetKind("List")
		collection.SetContinue(token)
		collection.Object["overview"] = map[string]interface{}{"complete": complete, "fetchedAt": now.Format(time.RFC3339), "reason": reason}
		result[kind.key] = collection
	}
	if len(result) == 0 {
		return nil, errors.New("Unknown overview section")
	}
	return result, nil
}

// The dashboard needs observations and resource identities, not full pod specs,
// annotations or literal environment values. Keep paginated snapshots bounded.
func overviewObject(key string, item unstructured.Unstructured) unstructured.Unstructured {
	result := unstructured.Unstructured{Object: map[string]interface{}{}}
	paths := [][]string{{"apiVersion"}, {"kind"}, {"metadata", "name"}, {"metadata", "namespace"}, {"metadata", "uid"}, {"metadata", "generation"}, {"metadata", "resourceVersion"}, {"metadata", "creationTimestamp"}}
	for _, name := range []string{"phase", "observedGeneration", "replicas", "readyReplicas", "availableReplicas", "updatedReplicas", "desiredNumberScheduled", "numberAvailable", "numberMisscheduled", "updatedNumberScheduled"} {
		paths = append(paths, []string{"status", name})
	}
	paths = append(paths, []string{"spec", "replicas"}, []string{"spec", "updateStrategy", "type"}, []string{"spec", "updateStrategy", "rollingUpdate", "partition"})
	if key == "nodes" {
		paths = append(paths, []string{"status", "allocatable", "cpu"}, []string{"status", "allocatable", "memory"})
	}
	if key == "nodeMetrics" || key == "podMetrics" {
		paths = append(paths, []string{"timestamp"}, []string{"window"}, []string{"usage"}, []string{"containers"})
	}
	if key == "events" {
		for _, name := range []string{"type", "reason", "involvedObject", "lastTimestamp", "eventTime", "series"} {
			paths = append(paths, []string{name})
		}
	}
	for _, path := range paths {
		if value, found, err := unstructured.NestedFieldCopy(item.Object, path...); err == nil && found {
			unstructured.SetNestedField(result.Object, value, path...)
		}
	}
	if conditions, found, _ := unstructured.NestedSlice(item.Object, "status", "conditions"); found {
		filtered := []interface{}{}
		for _, condition := range conditions {
			if c, ok := condition.(map[string]interface{}); ok {
				filtered = append(filtered, map[string]interface{}{"type": c["type"], "status": c["status"], "reason": c["reason"]})
			}
		}
		unstructured.SetNestedSlice(result.Object, filtered, "status", "conditions")
	}
	if key == "events" {
		message, _, _ := unstructured.NestedString(item.Object, "message")
		runes := []rune(message)
		if len(runes) > 512 {
			message = string(runes[:512]) + "…"
		}
		result.Object["message"] = message
	}
	return result
}

func overviewEventTime(event unstructured.Unstructured) time.Time {
	for _, fields := range [][]string{{"series", "lastObservedTime"}, {"lastTimestamp"}, {"eventTime"}, {"metadata", "creationTimestamp"}} {
		value, _, _ := unstructured.NestedString(event.Object, fields...)
		if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
			return parsed
		}
	}
	return time.Time{}
}
