package kubernetes

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOpenWithKeyKeepsClientKeyOutsideConfiguration(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	certificate := server.Certificate()
	keyDER, err := x509.MarshalPKCS8PrivateKey(server.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	config, err := json.Marshal(connectionConfig{
		Server:      server.URL,
		Token:       "fixture-token",
		CA:          string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw})),
		Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw})),
	})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(config, key) {
		t.Fatal("client key was embedded in configuration")
	}
	session, err := OpenWithKey(config, key)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	key[0] = 0
	if !bytes.HasPrefix(session.config.KeyData, []byte("-----BEGIN PRIVATE KEY-----")) {
		t.Fatal("session retained caller-owned key buffer")
	}
	retainedKey := session.config.KeyData
	session.Close()
	if session.config.KeyData != nil {
		t.Fatal("closed session still references client key")
	}
	for _, value := range retainedKey {
		if value != 0 {
			t.Fatal("closed session did not wipe client key bytes")
		}
	}
	if session.token.Load() != nil {
		t.Fatal("closed session retained bearer token")
	}
	session.SetToken("late-token")
	if session.token.Load() != nil {
		t.Fatal("closed session accepted another bearer token")
	}
}

func TestReviewedCreateDoesNotOverwriteRacingObject(t *testing.T) {
	for _, outcome := range []string{"racing-create", "created", "ownership-conflict"} {
		t.Run(outcome, func(t *testing.T) {
			creates, patches := 0, 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api":
					io.WriteString(w, `{"apiVersion":"v1","kind":"APIVersions","versions":["v1"]}`)
				case "/apis":
					io.WriteString(w, `{"apiVersion":"v1","kind":"APIGroupList","groups":[]}`)
				case "/api/v1":
					io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","namespaced":true,"kind":"ConfigMap","verbs":["get","create","patch"]}]}`)
				case "/api/v1/namespaces/default/configmaps":
					if r.Method != "POST" {
						t.Errorf("Unexpected method %s", r.Method)
					}
					creates++
					if outcome == "racing-create" {
						w.WriteHeader(409)
						io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409,"message":"Created by another editor"}`)
					} else {
						w.WriteHeader(201)
						io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"review","namespace":"default","uid":"created-uid","resourceVersion":"10"},"data":{"value":"reviewed"}}`)
					}
				case "/api/v1/namespaces/default/configmaps/review":
					if r.Method == "GET" {
						w.WriteHeader(404)
						io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`)
					} else if r.Method == "PATCH" {
						patches++
						var body map[string]interface{}
						json.NewDecoder(r.Body).Decode(&body)
						metadata := body["metadata"].(map[string]interface{})
						if metadata["uid"] != "created-uid" || metadata["resourceVersion"] != "10" || r.Header.Get("Content-Type") != "application/apply-patch+yaml" {
							t.Error("Creation was not followed by version-bound server-side apply")
						}
						if outcome == "ownership-conflict" {
							w.WriteHeader(409)
							io.WriteString(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`)
						} else {
							json.NewEncoder(w).Encode(body)
						}
					} else {
						t.Errorf("Unexpected method %s", r.Method)
					}
				default:
					t.Errorf("Unexpected path %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			s := sessionFor(t, server, nil)
			result, err := s.Call("reviewed-create", "apply", []byte(`{"manifest":"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: review\ndata:\n  value: reviewed\n","expected":{"/v1, Resource=configmaps/default/review":{"exists":false}}}`))
			if err != nil {
				t.Fatal(err)
			}
			if creates != 1 {
				t.Fatalf("Expected one atomic create, got %d: %s", creates, result)
			}
			if outcome == "racing-create" {
				if patches != 0 || !strings.Contains(string(result), "error") {
					t.Fatalf("Racing object overwritten: %s", result)
				}
			} else if patches != 1 {
				t.Fatalf("Expected one ownership apply, got %d", patches)
			}
			if outcome == "ownership-conflict" && !strings.Contains(string(result), "Created, but apply ownership") {
				t.Fatalf("Partial creation outcome lost: %s", result)
			}
			if outcome == "created" && !strings.Contains(string(result), `"result":"Applied"`) {
				t.Fatalf("Create failed: %s", result)
			}
		})
	}
}

func TestCancelBeforeQueuedOperationStarts(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("Cancelled operation contacted API") }))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if e := s.Prepare("queued"); e != nil {
		t.Fatal(e)
	}
	s.Cancel("queued")
	if _, e := s.Call("queued", "list", []byte(`{"resource":"pods"}`)); e != context.Canceled {
		t.Fatalf("Expected cancellation, got %v", e)
	}
	if len(s.operations) != 0 {
		t.Fatal("Completed cancellation retained operation")
	}
}

func TestOldCompletionCannotRemoveNewOperation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Session{ctx: ctx, operations: map[string]*operationState{}}
	_, oldDone := s.operation("same")
	newContext, newDone := s.operation("same")
	defer newDone()
	oldDone()
	s.Cancel("same")
	if newContext.Err() != context.Canceled {
		t.Fatal("Old completion removed active cancellation handle")
	}
}

func TestRejectedQueueDiscardsOnlyUnstartedOperations(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Session{ctx: ctx, operations: map[string]*operationState{}}
	if err := s.Prepare("rejected"); err != nil {
		t.Fatal(err)
	}
	s.Discard("rejected")
	if len(s.operations) != 0 {
		t.Fatal("Rejected request retained reservation")
	}
	active, done := s.operation("active")
	defer done()
	s.Discard("active")
	if active.Err() != nil || len(s.operations) != 1 {
		t.Fatal("Discard interrupted active operation")
	}
}

func sessionFor(t *testing.T, server *httptest.Server, extra map[string]interface{}) *Session {
	t.Helper()
	config := map[string]interface{}{"server": server.URL, "ca": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})), "token": "fixture-token"}
	for k, v := range extra {
		config[k] = v
	}
	raw, _ := json.Marshal(config)
	s, e := Open(raw)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	return s
}
func TestTLSAndCredentialIsolation(t *testing.T) {
	received := make(chan string, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}`))
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if _, e := s.Call("list", "list", []byte(`{"resource":"pods","namespace":"default"}`)); e != nil {
		t.Fatal(e)
	}
	if auth := <-received; auth != "Bearer fixture-token" {
		t.Fatalf("auth %s", auth)
	}
	raw, _ := json.Marshal(map[string]string{"server": server.URL, "token": "fixture-token"})
	untrusted, e := Open(raw)
	if e != nil {
		t.Fatal(e)
	}
	defer untrusted.Close()
	if _, e = untrusted.Call("untrusted", "list", []byte(`{"resource":"pods"}`)); e == nil {
		t.Fatal("untrusted certificate accepted")
	}
}

func TestGetRejectsSameNameReplacementWhenUIDIsSpecified(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"example","namespace":"default","uid":"replacement"}}`))
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	request := []byte(`{"resource":"pods","namespace":"default","name":"example","uid":"original"}`)
	if _, err := s.Call("get-guard", "get", request); err == nil || !strings.Contains(err.Error(), "replaced") {
		t.Fatalf("replacement was accepted: %v", err)
	}
	if _, err := s.Call("get-current", "get", []byte(`{"resource":"pods","namespace":"default","name":"example"}`)); err != nil {
		t.Fatalf("name-only lookup failed: %v", err)
	}
}

func TestTokenRotationUpdatesExistingClients(t *testing.T) {
	received := make(chan string, 2)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","items":[]}`))
	}))
	defer server.Close()
	session := sessionFor(t, server, nil)
	for _, token := range []string{"initial", "refreshed"} {
		session.SetToken(token)
		if _, err := session.Call(token, "list", []byte(`{"resource":"pods"}`)); err != nil {
			t.Fatal(err)
		}
		if actual := <-received; actual != "Bearer "+token {
			t.Fatal("credential rotation did not reach transport")
		}
	}
}

func TestHelmClientsNeverFollowCredentialRedirects(t *testing.T) {
	leaked := make(chan bool, 1)
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case leaked <- true:
		default:
		}
		w.WriteHeader(200)
	}))
	defer target.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if _, err := s.Call("helm-redirect", "helm", []byte(`{"action":"list","namespace":"default"}`)); err == nil {
		t.Fatal("Helm accepted API redirect")
	}
	select {
	case <-leaked:
		t.Fatal("Helm sent credentials to redirect destination")
	default:
	}
}
func TestTunnelPreservesServerIdentity(t *testing.T) {
	expectedHost := "fixture.internal"
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != expectedHost {
			t.Errorf("Host rewritten: %s", r.Host)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}`))
	}))
	defer server.Close()
	s := sessionFor(t, server, map[string]interface{}{"server": "https://" + expectedHost, "serverName": "example.com", "dialAddress": server.Listener.Addr().String()})
	if _, e := s.Call("tunnel", "list", []byte(`{"resource":"pods"}`)); e != nil {
		t.Fatal(e)
	}
}
func TestRedirectCannotLeakCredentials(t *testing.T) {
	leaked := false
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked = true }))
	defer target.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 302) }))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if _, e := s.Call("redirect", "list", []byte(`{"resource":"pods"}`)); e == nil {
		t.Fatal("redirect followed")
	}
	if _, e := s.Call("metadata-redirect", "relations", []byte(`{"resource":"pods","name":"fixture","namespace":"default","uid":"fixture"}`)); e == nil {
		t.Fatal("metadata redirect followed")
	}
	if leaked {
		t.Fatal("credentials left API authority")
	}
}
func TestCancellationStopsRequests(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(started); <-r.Context().Done(); close(cancelled) }))
	defer server.Close()
	s := sessionFor(t, server, nil)
	result := make(chan error, 1)
	go func() { _, e := s.Call("cancel", "list", []byte(`{"resource":"pods"}`)); result <- e }()
	<-started
	s.Cancel("cancel")
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("server request not cancelled")
	}
	if <-result == nil {
		t.Fatal("cancel succeeded unexpectedly")
	}
}
func TestImportNeverExecutesPlugins(t *testing.T) {
	input := []byte("apiVersion: v1\nkind: Config\nclusters:\n- name: cluster\n  cluster:\n    server: https://cluster.invalid\nusers:\n- name: user\n  user:\n    exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: NEVER_EXECUTE_THIS\n      interactiveMode: Never\ncontexts:\n- name: demo\n  context:\n    cluster: cluster\n    user: user\ncurrent-context: demo\n")
	out, e := ParseKubeconfig(input)
	if e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(string(out), "NEVER_EXECUTE_THIS") {
		t.Fatal("unsupported plugin was not reported")
	}
}
func TestDeleteRequiresUID(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unsafe deletion reached server") }))
	defer server.Close()
	s := sessionFor(t, server, nil)
	if _, e := s.Call("delete", "delete", []byte(`{"resource":"pods","name":"example"}`)); e == nil {
		t.Fatal("missing UID accepted")
	}
}
func TestManifestValidationMultipleDocuments(t *testing.T) {
	out, e := ValidateManifest([]byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: one\n---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: two\n"))
	if e != nil {
		t.Fatal(e)
	}
	var values []interface{}
	json.Unmarshal(out, &values)
	if len(values) != 2 {
		t.Fatal("multi-document manifest lost")
	}
}
func TestRejectUnexpectedTunnelDestination(t *testing.T) {
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	s := sessionFor(t, server, map[string]interface{}{"dialAddress": server.Listener.Addr().String()})
	_, e := s.config.Dial(context.Background(), "tcp", net.JoinHostPort("unrelated.invalid", "443"))
	if e == nil {
		t.Fatal("tunnel used for unrelated host")
	}
}
