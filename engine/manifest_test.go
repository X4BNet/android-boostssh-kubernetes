package kubernetes

import (
	"fmt"
	"strings"
	"testing"
)

func TestManifestFormattingMasksOnlyPresentation(t *testing.T) {
	raw := []byte("apiVersion: v1\nkind: Secret\nmetadata:\n  name: test\ndata:\n  token: Zml4dHVyZQ==\n---\napiVersion: review.boostssh.test/v1\nkind: Sample\nspec:\n  unknown: keep\n")
	masked, e := FormatManifest(raw, true)
	if e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(masked), "Zml4dHVyZQ==") || !strings.Contains(string(masked), "unknown: keep") {
		t.Fatal("redaction lost unknown fields or exposed a secret")
	}
	full, e := FormatManifest(raw, false)
	if e != nil || !strings.Contains(string(full), "Zml4dHVyZQ==") {
		t.Fatal("editor lost original secret")
	}
}

func TestSecretLastAppliedAnnotationIsMasked(t *testing.T) {
	raw := []byte(`{"apiVersion":"v1","kind":"Secret","metadata":{"name":"test","annotations":{"kubectl.kubernetes.io/last-applied-configuration":"secret-history","keep":"label"}},"data":{"token":"private-value"}}`)
	masked, err := FormatManifest(raw, true)
	if err != nil || strings.Contains(string(masked), "secret-history") || strings.Contains(string(masked), "private-value") || !strings.Contains(string(masked), "label") {
		t.Fatal("Secret history was exposed or unrelated metadata removed")
	}
	full, err := FormatManifest(raw, false)
	if err != nil || !strings.Contains(string(full), "secret-history") {
		t.Fatal("Original was not preserved for explicit editing")
	}
}

func TestStatelessResultsRejectExpandedYaml(t *testing.T) {
	// One small YAML anchor can expand to a result much larger than its input.
	manifest := "apiVersion: v1\nkind: ConfigMap\ndata:\n  base: &base " +
		strings.Repeat("a", 600*1024) + "\n"
	for i := 0; i < 30; i++ {
		manifest += fmt.Sprintf("  copy%d: *base\n", i)
	}
	if len(manifest) > maxStatelessInputBytes {
		t.Fatal("test input exceeded the IPC limit")
	}
	if _, err := FormatManifest([]byte(manifest), false); err == nil ||
		!strings.Contains(err.Error(), "16 MiB") {
		t.Fatalf("expanded formatted result was not bounded: %v", err)
	}
	if _, err := ValidateManifest([]byte(manifest)); err == nil ||
		!strings.Contains(err.Error(), "16 MiB") {
		t.Fatalf("expanded validated result was not bounded: %v", err)
	}
}
