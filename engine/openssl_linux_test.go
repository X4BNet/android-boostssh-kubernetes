//go:build linux && !android && goexperiment.systemcrypto && goexperiment.opensslcrypto

package kubernetes

import (
	"crypto/fips140"
	"crypto/sha256"
	"strings"
	"testing"
)

func TestOpenSSL35Backend(t *testing.T) {
	_ = sha256.Sum256([]byte("BoostSSH OpenSSL runtime interoperability"))
	if version := hostOpenSSLVersion(); !strings.HasPrefix(version, "OpenSSL 3.5.10 ") {
		t.Fatalf("Expected the tested OpenSSL 3.5.10 backend, got %q", version)
	}
	if fips140.Enabled() {
		t.Fatal("This integration does not require FIPS mode")
	}
}
