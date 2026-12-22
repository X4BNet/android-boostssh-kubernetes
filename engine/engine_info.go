package kubernetes

import (
	"encoding/json"
	"os"
	"runtime/debug"
)

// EngineInfo identifies the resolved dependencies in the running worker, not its UI label.
func EngineInfo() (string, error) {
	info := map[string]interface{}{"pid": os.Getpid(), "protocol": 1}
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, dependency := range build.Deps {
			switch dependency.Path {
			case "k8s.io/client-go", "k8s.io/kubectl", "helm.sh/helm/v4":
				info[dependency.Path] = dependency.Version
			}
		}
	}
	value, err := json.Marshal(info)
	return string(value), err
}
