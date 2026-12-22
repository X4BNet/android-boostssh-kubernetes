// faultproxy is a disposable test fixture, never linked into the Android engine.
// It commits one reviewed scale request upstream, then withholds the response
// until the app process is terminated. Only a generated fixture token is accepted.
package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	engine "github.com/X4BNet/android-boostssh-kubernetes/engine"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	api "k8s.io/client-go/tools/clientcmd/api"
)

type trackedMutation struct{}

func main() {
	configPath := flag.String("kubeconfig", "", "Disposable cluster configuration")
	out := flag.String("out", "", "Private fixture directory")
	port := flag.Int("port", 16444, "Loopback listener")
	host := flag.String("client-host", "10.0.2.2", "Emulator host alias")
	action := flag.String("action", "scale", "scale, apply, delete or helm")
	flag.Parse()
	if !strings.Contains("|scale|apply|delete|helm|", "|"+*action+"|") {
		log.Fatal("Unsupported action")
	}
	if *out == "" || *configPath == "" {
		log.Fatal("kubeconfig and out are required")
	}
	must(os.MkdirAll(*out, 0700))
	upstream, err := clientcmd.BuildConfigFromFlags("", *configPath)
	must(err)
	seed(*configPath, *action)
	target, err := url.Parse(upstream.Host)
	must(err)
	transport, err := rest.TransportFor(upstream)
	must(err)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	must(err)
	template := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "BoostSSH process-death fixture"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(12 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true, IsCA: true, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP(*host)}}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	must(err)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate})
	secret := make([]byte, 32)
	_, err = rand.Read(secret)
	must(err)
	token := base64.RawURLEncoding.EncodeToString(secret)
	config := api.Config{APIVersion: "v1", Kind: "Config", CurrentContext: "interrupted-mutation", Clusters: map[string]*api.Cluster{"fixture": {Server: fmt.Sprintf("https://%s:%d", *host, *port), CertificateAuthorityData: ca}}, AuthInfos: map[string]*api.AuthInfo{"fixture": {Token: token}}, Contexts: map[string]*api.Context{"interrupted-mutation": {Cluster: "fixture", AuthInfo: "fixture", Namespace: "boostssh-review"}}}
	raw, err := clientcmd.Write(config)
	must(err)
	must(os.WriteFile(filepath.Join(*out, "kubeconfig"), raw, 0600))
	var commits, attempts atomic.Int32
	var stateLock sync.Mutex
	writeState := func(closed bool) {
		stateLock.Lock()
		defer stateLock.Unlock()
		raw, _ := json.Marshal(map[string]any{"commits": commits.Load(), "attempts": attempts.Load(), "action": *action, "closed": closed})
		must(os.WriteFile(filepath.Join(*out, "state.next.json"), raw, 0600))
		must(os.Rename(filepath.Join(*out, "state.next.json"), filepath.Join(*out, "state.json")))
		// Live observers use the pipe. The file is read only after clean shutdown,
		// avoiding Windows read/rename sharing races in the external commit oracle.
		_, err := fmt.Fprintln(os.Stdout, string(raw))
		must(err)
	}
	writeState(false)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Context().Value(trackedMutation{}) == true && response.StatusCode < 300 {
			commits.Add(1)
			writeState(false)
			<-response.Request.Context().Done()
			return response.Request.Context().Err()
		}
		return nil
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "Fixture authorization required", 401)
			return
		}
		r.Header.Del("Authorization")
		if matches(r, *action) {
			preview, err := deletePreview(w, r)
			if err != nil {
				http.Error(w, "Invalid fixture delete options", http.StatusBadRequest)
				return
			}
			if !preview {
				attempts.Add(1)
				writeState(false)
				r = r.WithContext(context.WithValue(r.Context(), trackedMutation{}, true))
			}
		}
		proxy.ServeHTTP(w, r)
	})
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	must(err)
	tlsListener := tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{certificate}, PrivateKey: key}}})
	fmt.Fprintln(os.Stderr, "Disposable mutation fixture ready")
	must(serveAndDrain(tlsListener, handler, os.Stdin))
	// Shutdown has drained all handlers, including the withheld committed response.
	// A closed snapshot and successful process exit are required before reading it.
	writeState(true)
}

func serveAndDrain(listener net.Listener, handler http.Handler, commands io.Reader) error {
	server := &http.Server{Handler: handler}
	finished := make(chan error, 1)
	go func() {
		command := bufio.NewReaderSize(commands, 64)
		line, err := command.ReadSlice('\n')
		if err != nil || string(line) != "finish\n" {
			finished <- errors.New("Expected mutation fixture finish command")
			_ = server.Close()
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		finished <- server.Shutdown(ctx)
	}()
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-finished
}
func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func matches(r *http.Request, action string) bool {
	if r.URL.Query().Get("dryRun") != "" {
		return false
	}
	method, path := "PATCH", "/deployments/terminal-fixture"
	switch action {
	case "apply":
		path = "/configmaps/boostssh-interrupted-apply"
	case "delete":
		method, path = "DELETE", "/configmaps/boostssh-interrupted-delete"
	case "helm":
		method, path = "DELETE", "/configmaps/boostssh-interrupted-helm"
	}
	return r.Method == method && strings.HasSuffix(r.URL.Path, path)
}

func deletePreview(w http.ResponseWriter, r *http.Request) (bool, error) {
	if r.Method != http.MethodDelete || r.Body == nil {
		return false, nil
	}
	body := http.MaxBytesReader(w, r.Body, 64<<10)
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		return false, err
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if len(raw) == 0 {
		return false, nil
	}
	var options struct {
		DryRun []string `json:"dryRun"`
	}
	if err := json.Unmarshal(raw, &options); err != nil {
		return false, err
	}
	return len(options.DryRun) > 0, nil
}
func seed(path, action string) {
	if action == "scale" {
		return
	}
	raw, err := os.ReadFile(path)
	must(err)
	parsed, err := engine.ParseKubeconfig(raw)
	must(err)
	var configs []json.RawMessage
	must(json.Unmarshal(parsed, &configs))
	session, err := engine.Open(configs[0])
	must(err)
	defer session.Close()
	var request map[string]any
	method := "apply"
	if action == "helm" {
		session.Call("cleanup-previous-fixture", "helm", []byte(`{"action":"uninstall","namespace":"boostssh-review","name":"boostssh-interrupted-helm"}`))
		var archive bytes.Buffer
		gz := gzip.NewWriter(&archive)
		tarball := tar.NewWriter(gz)
		for name, value := range map[string]string{
			"fixture/Chart.yaml":        "apiVersion: v2\nname: fixture\nversion: 0.1.0\n",
			"fixture/templates/cm.yaml": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: boostssh-interrupted-helm\ndata:\n  value: original\n",
		} {
			must(tarball.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(value))}))
			_, err = tarball.Write([]byte(value))
			must(err)
		}
		must(tarball.Close())
		must(gz.Close())
		request = map[string]any{"action": "install", "namespace": "boostssh-review", "name": "boostssh-interrupted-helm", "archive": base64.StdEncoding.EncodeToString(archive.Bytes())}
		method = "helm"
	} else {
		request = map[string]any{"namespace": "boostssh-review", "manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: boostssh-interrupted-" + action + "\ndata:\n  value: original\n"}
	}
	data, err := json.Marshal(request)
	must(err)
	result, err := session.Call("seed", method, data)
	must(err)
	if bytes.Contains(result, []byte(`"error"`)) {
		log.Fatal("Fixture seed failed")
	}
}
