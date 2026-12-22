package stateless

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	yaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sort"
)

// ValidateManifest parses without contacting a cluster or invoking plugins.
func ValidateManifest(data []byte) (boundResult []byte, boundError error) {
	defer func() { boundError = bindingError(boundError) }()
	if len(data) > maxStatelessInputBytes {
		return nil, errors.New("Manifest exceeds 8 MiB")
	}

	d := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
	objects := []interface{}{}
	for {
		var o map[string]interface{}
		e := d.Decode(&o)
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, e
		}
		if len(o) > 0 {
			objects = append(objects, o)
		}
	}
	if len(objects) == 0 {
		return nil, errors.New("No resources found")
	}
	result, err := json.Marshal(objects)
	if err != nil {
		return nil, err
	}
	if len(result) > maxStatelessOutputBytes {
		return nil, errors.New("Validated manifest exceeds 16 MiB")
	}
	return result, nil
}

// ParseKubeconfig never calls clientcmd.ClientConfig or any exec/auth plugin.
func ParseKubeconfig(data []byte) (boundResult []byte, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	if len(data) > maxStatelessInputBytes {
		return nil, errors.New("Kubeconfig exceeds 8 MiB")
	}
	cfg, err := clientcmd.Load(data)
	if err != nil {
		return nil, errors.New("Invalid kubeconfig YAML")
	}
	out := []map[string]interface{}{}
	names := make([]string, 0, len(cfg.Contexts))
	for name := range cfg.Contexts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		c := cfg.Contexts[name]
		cluster := cfg.Clusters[c.Cluster]
		auth := cfg.AuthInfos[c.AuthInfo]
		if cluster == nil || (auth == nil && c.AuthInfo != "") {
			continue
		}
		// An omitted user is a valid anonymous context. Keep it available so users
		// can test public discovery or supply credentials in the editor.
		if auth == nil {
			auth = &clientcmdapi.AuthInfo{}
		}
		files := map[string]string{"ca": cluster.CertificateAuthority, "certificate": auth.ClientCertificate, "key": auth.ClientKey, "token": auth.TokenFile}
		// Embedded certificate data takes precedence over file references in the
		// kubeconfig schema. Never ask Android to resolve an overridden host path.
		for key, data := range map[string][]byte{"ca": cluster.CertificateAuthorityData, "certificate": auth.ClientCertificateData, "key": auth.ClientKeyData} {
			if len(data) > 0 {
				files[key] = ""
			}
		}
		item := map[string]interface{}{"name": name, "context": name, "namespace": c.Namespace, "server": cluster.Server, "ca": string(cluster.CertificateAuthorityData), "certificate": string(auth.ClientCertificateData), "key": string(auth.ClientKeyData), "token": auth.Token, "serverName": cluster.TLSServerName, "insecure": cluster.InsecureSkipTLSVerify, "proxy": cluster.ProxyURL,
			"files": files, "current": name == cfg.CurrentContext}
		if auth.AuthProvider != nil && auth.AuthProvider.Name == "oidc" {
			item["oidc"] = auth.AuthProvider.Config
			item["token"] = auth.AuthProvider.Config["id-token"]
		}
		if auth.Exec != nil {
			item["unsupportedPlugin"] = auth.Exec.Command
			item["pluginArgs"] = auth.Exec.Args
		}
		if auth.Username != "" || auth.Password != "" {
			item["unsupportedAuthentication"] = "Basic authentication is not supported; use a token, certificate or OIDC"
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil, errors.New("Kubeconfig contains no complete contexts")
	}
	result, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(result) > maxStatelessOutputBytes {
		return nil, errors.New("Parsed kubeconfig exceeds 16 MiB")
	}
	return result, nil
}
