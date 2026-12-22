package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"testing"
	"time"
)

func TestLiveStorageAndClusterScopedMultiVersionCRD(t *testing.T) {
	s := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	name := fmt.Sprintf("variant-%d", time.Now().UnixNano())
	mode := storage.VolumeBindingImmediate
	sc, err := s.typed.StorageV1().StorageClasses().Create(ctx, &storage.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Provisioner: "kubernetes.io/no-provisioner", VolumeBindingMode: &mode}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.typed.StorageV1().StorageClasses().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	pv, err := s.typed.CoreV1().PersistentVolumes().Create(ctx, &core.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: core.PersistentVolumeSpec{StorageClassName: name, Capacity: core.ResourceList{core.ResourceStorage: resource.MustParse("1Mi")}, AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}, PersistentVolumeReclaimPolicy: core.PersistentVolumeReclaimRetain, PersistentVolumeSource: core.PersistentVolumeSource{HostPath: &core.HostPathVolumeSource{Path: "/tmp/" + name}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.typed.CoreV1().PersistentVolumes().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	claim, err := s.typed.CoreV1().PersistentVolumeClaims("boostssh-review").Create(ctx, &core.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: core.PersistentVolumeClaimSpec{StorageClassName: &name, VolumeName: name, AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}, Resources: core.VolumeResourceRequirements{Requests: core.ResourceList{core.ResourceStorage: resource.MustParse("1Mi")}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.typed.CoreV1().PersistentVolumeClaims("boostssh-review").Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	for claim.Status.Phase != core.ClaimBound {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
		claim, err = s.typed.CoreV1().PersistentVolumeClaims("boostssh-review").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []request{{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses", Name: name, UID: string(sc.UID)}, {Resource: "persistentvolumes", Name: name, UID: string(pv.UID)}, {Resource: "persistentvolumeclaims", Namespace: "boostssh-review", Name: name, UID: string(claim.UID)}} {
		raw := callFixture(t, s, "get", r)
		var object map[string]any
		json.Unmarshal(raw, &object)
		if object["metadata"].(map[string]any)["uid"] != r.UID {
			t.Fatal("Storage identity lost")
		}
	}
	client, err := extclient.NewForConfig(s.config)
	if err != nil {
		t.Fatal(err)
	}
	preserve := true
	plural := "widgets" + fmt.Sprint(time.Now().UnixNano())
	crdName := plural + ".review.boostssh.test"
	versions := []ext.CustomResourceDefinitionVersion{}
	for _, v := range []string{"v1", "v1alpha1"} {
		versions = append(versions, ext.CustomResourceDefinitionVersion{Name: v, Served: true, Storage: v == "v1", Schema: &ext.CustomResourceValidation{OpenAPIV3Schema: &ext.JSONSchemaProps{Type: "object", XPreserveUnknownFields: &preserve}}})
	}
	_, err = client.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &ext.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: crdName}, Spec: ext.CustomResourceDefinitionSpec{Group: "review.boostssh.test", Scope: ext.ClusterScoped, Names: ext.CustomResourceDefinitionNames{Plural: plural, Kind: "ClusterWidget"}, Versions: versions}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.ApiextensionsV1().CustomResourceDefinitions().Delete(context.Background(), crdName, metav1.DeleteOptions{})
	})
	for {
		crd, err := client.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crdName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ready := false
		for _, c := range crd.Status.Conditions {
			ready = ready || c.Type == ext.Established && c.Status == ext.ConditionTrue
		}
		if ready {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
	}
	manifest := fmt.Sprintf("apiVersion: review.boostssh.test/v1alpha1\nkind: ClusterWidget\nmetadata:\n  name: %s\nspec:\n  futureField:\n    nested: preserved\n", name)
	raw := callFixture(t, s, "apply", map[string]any{"manifest": manifest, "namespace": "boostssh-review"})
	var results []map[string]any
	json.Unmarshal(raw, &results)
	if results[0]["error"] != nil {
		t.Fatalf("CRD apply: %s", raw)
	}
	for _, version := range []string{"v1alpha1", "v1"} {
		object, err := s.client.Resource(schema.GroupVersionResource{Group: "review.boostssh.test", Version: version, Resource: plural}).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if object.GetNamespace() != "" || object.Object["spec"].(map[string]any)["futureField"].(map[string]any)["nested"] != "preserved" {
			t.Fatal("CRD scope or unknown fields changed")
		}
	}
}
