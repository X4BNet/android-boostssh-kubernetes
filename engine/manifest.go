package kubernetes

import "github.com/X4BNet/android-boostssh-kubernetes/engine/stateless"

const maxStatelessInputBytes = 8 * 1024 * 1024
const maxStatelessOutputBytes = 16 * 1024 * 1024

func FormatManifest(data []byte, mask bool) ([]byte, error) {
	return stateless.FormatManifest(data, mask)
}
