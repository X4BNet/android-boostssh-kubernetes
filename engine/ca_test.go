package kubernetes

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fixtureCertificate struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	pem         string
	keyPEM      string
}

func issueCertificate(t *testing.T, name string, ca bool, parent *fixtureCertificate) fixtureCertificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), BasicConstraintsValid: true, IsCA: ca, KeyUsage: x509.KeyUsageDigitalSignature}
	if ca {
		template.KeyUsage |= x509.KeyUsageCertSign
	} else {
		template.DNSNames = []string{name}
		template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	issuer, issuerKey := template, key
	if parent != nil {
		issuer, issuerKey = parent.certificate, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, &key.PublicKey, issuerKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return fixtureCertificate{certificate, key, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))}
}

func parseContext(t *testing.T, cluster, user string) map[string]interface{} {
	t.Helper()
	config := "apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n" + cluster + "\nusers:\n- name: fixture\n  user:\n" + user + "\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\n"
	raw, err := ParseKubeconfig([]byte(config))
	if err != nil {
		t.Fatal(err)
	}
	var contexts []map[string]interface{}
	if err := json.Unmarshal(raw, &contexts); err != nil || len(contexts) != 1 {
		t.Fatalf("Cannot parse fixture context: %v", err)
	}
	return contexts[0]
}

func TestImportedPrivateCAAndCertificateChain(t *testing.T) {
	root := issueCertificate(t, "fixture root", true, nil)
	intermediate := issueCertificate(t, "fixture intermediate", true, &root)
	leaf := issueCertificate(t, "api.fixture.test", false, &intermediate)
	unrelated := issueCertificate(t, "unrelated root", true, nil)
	pair, err := tls.X509KeyPair([]byte(leaf.pem+intermediate.pem), []byte(leaf.keyPEM))
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("Imported credentials missing")
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"apiVersion":"v1","kind":"PodList","items":[]}`)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	server.StartTLS()
	defer server.Close()

	for _, route := range []string{"direct", "ssh-dial"} {
		for _, trust := range []string{"embedded", "referenced-file", "pem-bundle", "missing", "wrong-ca", "wrong-hostname"} {
			t.Run(route+"/"+trust, func(t *testing.T) {
				ca := root.pem
				if trust == "pem-bundle" {
					ca = unrelated.pem + root.pem
				} else if trust == "wrong-ca" {
					ca = unrelated.pem
				}
				cluster := "    server: " + server.URL
				if trust == "referenced-file" {
					cluster += "\n    certificate-authority: relative/cluster-ca.pem"
				} else if trust != "missing" {
					cluster += "\n    certificate-authority-data: " + base64.StdEncoding.EncodeToString([]byte(ca))
				}
				config := parseContext(t, cluster, "    token: fixture-token")
				if trust == "referenced-file" {
					if config["files"].(map[string]interface{})["ca"] != "relative/cluster-ca.pem" || config["ca"] != "" {
						t.Fatal("Referenced CA must be resolved explicitly, never read from the host")
					}
					// The Android picker supplies the explicitly selected file contents.
					config["ca"] = ca
				}
				if route == "ssh-dial" {
					config["server"] = "https://api.fixture.test"
					config["dialAddress"] = server.Listener.Addr().String()
				}
				if trust == "wrong-hostname" {
					config["serverName"] = "different.fixture.test"
				}
				raw, _ := json.Marshal(config)
				session, err := Open(raw)
				if err != nil {
					t.Fatal(err)
				}
				defer session.Close()
				before := requests
				_, err = session.Call("private-ca", "list", []byte(`{"resource":"pods"}`))
				mustFail := trust == "missing" || trust == "wrong-ca" || trust == "wrong-hostname"
				if mustFail {
					if err == nil || requests != before {
						t.Fatalf("Untrusted TLS reached authenticated API: %v", err)
					}
				} else if err != nil || requests != before+1 {
					t.Fatalf("Imported CA could not verify server chain: %v", err)
				}
			})
		}
	}
}

func TestKubeconfigEmbeddedCertificatesOverrideFileReferences(t *testing.T) {
	root := issueCertificate(t, "fixture root", true, nil)
	config := parseContext(t, fmt.Sprintf("    server: https://api.fixture.test\n    certificate-authority: absent-ca.pem\n    certificate-authority-data: %s", base64.StdEncoding.EncodeToString([]byte(root.pem))),
		fmt.Sprintf("    client-certificate: absent-cert.pem\n    client-certificate-data: %s\n    client-key: absent-key.pem\n    client-key-data: %s", base64.StdEncoding.EncodeToString([]byte(root.pem)), base64.StdEncoding.EncodeToString([]byte(root.keyPEM))))
	files := config["files"].(map[string]interface{})
	for _, key := range []string{"ca", "certificate", "key"} {
		if files[key] != "" || config[key] == "" {
			t.Fatalf("Embedded %s must override its file reference", key)
		}
	}
}

func TestKubeconfigAllowsContextWithoutUser(t *testing.T) {
	raw, err := ParseKubeconfig([]byte("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: https://api.fixture.test\ncontexts:\n- name: anonymous\n  context:\n    cluster: fixture\n"))
	if err != nil || !strings.Contains(string(raw), `"context":"anonymous"`) {
		t.Fatalf("Valid anonymous context disappeared: %s %v", raw, err)
	}
}

func TestInvalidClusterCADoesNotFallBackToSystemTrust(t *testing.T) {
	_, err := Open([]byte(`{"server":"https://api.fixture.test","ca":"not a PEM certificate"}`))
	if err == nil || !strings.Contains(err.Error(), "CA certificate") {
		t.Fatalf("Malformed CA requires an actionable error, got %v", err)
	}
}
