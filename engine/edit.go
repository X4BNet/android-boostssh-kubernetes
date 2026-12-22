package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	jsonpatch "github.com/evanphx/json-patch/v5"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/kubectl/pkg/scheme"
)

// edit patches an existing object using the original draft as the diff base.
// The live object is the review base, and its version guards both PATCH calls.
func (s *Session) edit(ctx context.Context, r request) (interface{}, error) {
	result := map[string]interface{}{
		"kind": r.Resource, "namespace": r.Namespace, "name": r.Name,
	}
	results := []map[string]interface{}{result}
	reject := func(message string) (interface{}, error) {
		result["error"] = message
		return results, nil
	}
	if r.UID == "" || r.Name == "" || r.Resource == "" || (!r.DryRun && r.ResourceVersion == "") {
		return reject("Refresh the resource before editing it")
	}
	original, err := editDocument(r.Original)
	if err != nil {
		return reject("The original YAML could not be read. Reopen the resource before editing.")
	}
	edited, err := editDocument(r.Manifest)
	if err != nil {
		return reject(err.Error())
	}
	result["kind"] = original.GetKind()
	if original.GetUID() != types.UID(r.UID) ||
		original.GetName() != r.Name || original.GetNamespace() != r.Namespace ||
		original.GroupVersionKind().GroupVersion() != r.gvr().GroupVersion() ||
		edited.GroupVersionKind() != original.GroupVersionKind() ||
		edited.GetName() != r.Name || edited.GetNamespace() != r.Namespace ||
		(edited.GetUID() != "" && edited.GetUID() != original.GetUID()) {
		return reject("A live edit must keep the same API version, kind, namespace, name and UID")
	}
	client := s.resource(r)
	live, err := client.Get(ctx, r.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return reject("The resource no longer exists. Reopen it to start a new edit.")
	}
	if err != nil {
		return reject(err.Error())
	}
	if live.GetUID() != original.GetUID() || live.GroupVersionKind() != original.GroupVersionKind() {
		return reject("The resource was replaced. Reopen it to start a new edit.")
	}
	version := live.GetResourceVersion()
	if version == "" {
		return reject("The server did not return a resource version")
	}
	if !r.DryRun && r.ResourceVersion != version {
		result["stale"] = true
		return reject("The resource changed after review")
	}
	reference := map[string]string{
		"group": r.Group, "version": r.Version, "resource": r.Resource,
		"namespace": r.Namespace, "name": r.Name, "uid": r.UID,
	}
	result["reference"] = reference
	if r.DryRun {
		result["before"] = live.Object
	}
	patch, patchType, err := editPatch(original, edited)
	if err != nil {
		return reject(err.Error())
	}
	if bytes.Equal(patch, []byte("{}")) {
		result["unchanged"] = true
		result["object"] = live.Object
		return results, nil
	}
	var update map[string]json.RawMessage
	if err = json.Unmarshal(patch, &update); err != nil {
		return reject(err.Error())
	}
	metadata := map[string]json.RawMessage{}
	if raw, ok := update["metadata"]; ok {
		if err = json.Unmarshal(raw, &metadata); err != nil || metadata == nil {
			return reject("A live edit must keep resource metadata")
		}
	}
	metadata["uid"], _ = json.Marshal(r.UID)
	metadata["resourceVersion"], _ = json.Marshal(version)
	update["metadata"], _ = json.Marshal(metadata)
	patch, _ = json.Marshal(update)
	options := metav1.PatchOptions{FieldManager: "boostssh-edit", FieldValidation: "Strict"}
	if r.DryRun {
		options.DryRun = []string{metav1.DryRunAll}
	}
	applied, err := client.Patch(ctx, r.Name, patchType, patch, options)
	if apierrors.IsConflict(err) {
		result["stale"] = true
		return reject("The resource changed while checking this edit")
	}
	if err != nil {
		if !r.DryRun && !apierrors.IsInvalid(err) && !apierrors.IsForbidden(err) && !apierrors.IsBadRequest(err) {
			result["outcome"] = "Outcome unknown. Refresh the resource before repeating this edit."
		}
		return reject(err.Error())
	}
	result["object"] = applied.Object
	return results, nil
}

func editDocument(manifest string) (*unstructured.Unstructured, error) {
	if len(manifest) > 8*1024*1024 {
		return nil, errors.New("Manifest exceeds 8 MiB")
	}
	raw, err := ValidateManifest([]byte(manifest))
	if err != nil {
		// Parser diagnostics can contain the source line, including Secret values.
		return nil, errors.New("Check the YAML syntax before reviewing")
	}
	var documents []json.RawMessage
	if err := json.Unmarshal(raw, &documents); err != nil || len(documents) != 1 {
		return nil, errors.New("A live edit must contain exactly one resource. Use Apply YAML for multiple resources.")
	}
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(documents[0]); err != nil {
		return nil, errors.New("The YAML must describe a Kubernetes resource")
	}
	return obj, nil
}

func editPatch(original, edited *unstructured.Unstructured) ([]byte, types.PatchType, error) {
	clean := func(object *unstructured.Unstructured) ([]byte, error) {
		copy := object.DeepCopy()
		delete(copy.Object, "status")
		for _, field := range []string{
			"uid", "resourceVersion", "generation", "managedFields",
			"creationTimestamp", "deletionTimestamp", "deletionGracePeriodSeconds",
		} {
			unstructured.RemoveNestedField(copy.Object, "metadata", field)
		}
		return json.Marshal(copy.Object)
	}
	before, err := clean(original)
	if err != nil {
		return nil, "", err
	}
	after, err := clean(edited)
	if err != nil {
		return nil, "", err
	}
	versioned, err := scheme.Scheme.New(original.GroupVersionKind())
	if runtime.IsNotRegisteredError(err) {
		patch, err := jsonpatch.CreateMergePatch(before, after)
		return patch, types.MergePatchType, err
	}
	if err != nil {
		return nil, "", err
	}
	patch, err := strategicpatch.CreateTwoWayMergePatch(before, after, versioned)
	return patch, types.StrategicMergePatchType, err
}
