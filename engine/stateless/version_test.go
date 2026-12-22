package stateless

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServerVersionPreservesTLSIdentityOverTunnelAndUsesCredentials(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/version" || r.Host != "cluster.invalid" || r.Header.Get("Authorization") != "Bearer fixture" || len(r.TLS.PeerCertificates) != 1 {
			t.Errorf("Incorrect version probe route, identity or credentials")
			w.WriteHeader(403)
			return
		}
		fmt.Fprint(w, `{"gitVersion":"v1.37.1+k3s1"}`)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	cert := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
	key, err := x509.MarshalPKCS8PrivateKey(server.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
	config := map[string]any{"server": "https://cluster.invalid/prefix", "serverName": "example.com", "dialAddress": server.Listener.Addr().String(), "ca": cert, "certificate": cert, "token": "fixture"}
	data, _ := json.Marshal(config)
	actual, err := ServerVersion(data, keyPEM)
	if err != nil || actual != "v1.37.1+k3s1" {
		t.Fatalf("version = %q, error = %v", actual, err)
	}
	for _, field := range []string{"ca", "serverName"} {
		bad := map[string]any{}
		for k, v := range config {
			bad[k] = v
		}
		if field == "ca" {
			bad[field] = ""
		} else {
			bad[field] = "wrong.invalid"
		}
		data, _ = json.Marshal(bad)
		if _, err := ServerVersion(data, keyPEM); err == nil {
			t.Fatalf("Invalid %s accepted", field)
		}
	}
}

func TestServerVersionRejectsRedirectsOversizedAndMalformedResponses(t *testing.T) {
	for _, response := range []string{"redirect", strings.Repeat("x", 65537), `{"major":"1"}`} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if response == "redirect" {
				http.Redirect(w, r, "https://different.invalid/version", 302)
				return
			}
			fmt.Fprint(w, response)
		}))
		data, _ := json.Marshal(map[string]any{"server": server.URL, "ca": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))})
		_, err := ServerVersion(data, nil)
		server.Close()
		if err == nil {
			t.Fatal("Invalid server version response accepted")
		}
	}
}
