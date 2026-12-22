package stateless

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	kyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

const maxStatelessInputBytes = 8 * 1024 * 1024
const maxStatelessOutputBytes = 16 * 1024 * 1024

// FormatManifest produces readable YAML without losing unknown CRD fields.
// Redaction is presentation-only; masked documents must never be applied.
func FormatManifest(data []byte, maskSecrets bool) (boundResult []byte, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	if len(data) > maxStatelessInputBytes {
		return nil, errors.New("Manifest exceeds 8 MiB")
	}
	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
	var output bytes.Buffer
	for {
		var object map[string]interface{}
		err := decoder.Decode(&object)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(object) == 0 {
			continue
		}
		if metadata, ok := object["metadata"].(map[string]interface{}); ok {
			delete(metadata, "managedFields")
		}
		if maskSecrets {
			maskManifestObject(object)
		}
		raw, err := json.Marshal(object)
		if err != nil {
			return nil, err
		}
		out, err := yaml.JSONToYAML(raw)
		if err != nil {
			return nil, err
		}
		separator := 0
		if output.Len() > 0 {
			separator = len("---\n")
		}
		if len(out) > maxStatelessOutputBytes-output.Len()-separator {
			return nil, errors.New("Formatted manifest exceeds 16 MiB")
		}
		if separator != 0 {
			output.WriteString("---\n")
		}
		output.Write(out)
	}
	return output.Bytes(), nil
}
func maskManifestObject(value interface{}) {
	switch object := value.(type) {
	case map[string]interface{}:
		if object["kind"] == "Secret" {
			if metadata, ok := object["metadata"].(map[string]interface{}); ok {
				if annotations, ok := metadata["annotations"].(map[string]interface{}); ok {
					if _, exists := annotations["kubectl.kubernetes.io/last-applied-configuration"]; exists {
						annotations["kubectl.kubernetes.io/last-applied-configuration"] = "<hidden>"
					}
				}
			}
			for _, key := range []string{"data", "stringData"} {
				if entries, ok := object[key].(map[string]interface{}); ok {
					for name := range entries {
						entries[name] = "<hidden>"
					}
				}
			}
		}
		for _, child := range object {
			maskManifestObject(child)
		}
	case []interface{}:
		for _, child := range object {
			maskManifestObject(child)
		}
	}
}
