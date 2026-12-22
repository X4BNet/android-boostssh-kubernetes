package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestLiveMixedApplyAndRevokedPermission(t *testing.T) {
	admin := fixtureSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("boostssh-revoke-%d", time.Now().UnixNano())
	ns := "boostssh-review"
	roles := admin.typed.RbacV1().Roles(ns)
	bindings := admin.typed.RbacV1().RoleBindings(ns)
	_, err := roles.Create(ctx, &rbac.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "delete", "create", "patch"}}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { roles.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	_, err = bindings.Create(ctx, &rbac.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}, RoleRef: rbac.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: name}, Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: "reader", Namespace: ns}}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bindings.Delete(context.Background(), name, metav1.DeleteOptions{}) })
	object, err := admin.typed.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.typed.CoreV1().ConfigMaps(ns).Delete(context.Background(), name, metav1.DeleteOptions{}) })
	token, err := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_READER_TOKEN"))
	if err != nil {
		t.Fatal("Required reader token missing:", err)
	}
	config, err := os.ReadFile(os.Getenv("BOOSTSSH_KUBE_FIXTURE"))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseKubeconfig(config)
	if err != nil {
		t.Fatal(err)
	}
	var profiles []map[string]interface{}
	json.Unmarshal(parsed, &profiles)
	delete(profiles[0], "certificate")
	delete(profiles[0], "key")
	profiles[0]["token"] = strings.TrimSpace(string(token))
	raw, _ := json.Marshal(profiles[0])
	reader, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	r := request{Resource: "configmaps", Namespace: ns, Name: name, UID: string(object.UID), Action: "delete"}
	allowed := func(want bool) {
		t.Helper()
		for {
			result := callFixture(t, reader, "access", r)
			if bytes.Contains(result, []byte(fmt.Sprintf(`"allowed":%t`, want))) {
				return
			}
			if ctx.Err() != nil {
				t.Fatal("Authorization did not converge", ctx.Err())
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	allowed(true)
	manifest := fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s-ok\ndata:\n  value: accepted\n---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: %s-denied\nstringData:\n  value: private-fixture\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\ndata:\n  value: must-not-overwrite\n", name, name, name)
	target := (schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).String() + "/" + ns + "/" + name
	requestData, _ := json.Marshal(map[string]any{"namespace": ns, "manifest": manifest,
		"expected": map[string]any{target: map[string]any{"exists": true, "uid": "old-replaced-uid", "resourceVersion": object.ResourceVersion}}})
	results, err := reader.Call("mixed-apply", "apply", requestData)
	if err != nil {
		t.Fatal(err)
	}
	var outcomes []map[string]any
	if err := json.Unmarshal(results, &outcomes); err != nil {
		t.Fatal(err)
	}
	if len(outcomes) != 3 || outcomes[0]["error"] != nil || !strings.Contains(fmt.Sprint(outcomes[1]["error"]), "forbidden") || !strings.Contains(fmt.Sprint(outcomes[2]["error"]), "changed after preview") {
		t.Fatalf("Per-target partial outcomes lost: %s", results)
	}
	t.Cleanup(func() {
		admin.typed.CoreV1().ConfigMaps(ns).Delete(context.Background(), name+"-ok", metav1.DeleteOptions{})
	})
	accepted, err := admin.typed.CoreV1().ConfigMaps(ns).Get(ctx, name+"-ok", metav1.GetOptions{})
	if err != nil || accepted.Data["value"] != "accepted" {
		t.Fatal("Successful partial apply did not persist", err)
	}
	if _, err := admin.typed.CoreV1().Secrets(ns).Get(ctx, name+"-denied", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("Forbidden target changed", err)
	}
	unchanged, err := admin.typed.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil || len(unchanged.Data) != 0 {
		t.Fatal("Replaced target was overwritten", err)
	}
	if err := bindings.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	allowed(false)
	raw, _ = json.Marshal(r)
	if _, err := reader.Call("permission-revoked", "delete", raw); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("Revoked delete was accepted: %v", err)
	}
	remaining, err := admin.typed.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil || remaining.UID != object.UID {
		t.Fatal("Denied mutation changed its target", err)
	}
}
