package kubernetes

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCronJobPreservesJobTemplateMetadata(t *testing.T) {
	var created map[string]interface{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "POST" {
			raw, _ := io.ReadAll(r.Body)
			object, _, err := scheme.Codecs.UniversalDeserializer().Decode(raw, nil, nil)
			if err != nil {
				t.Errorf("decode %s: %v", r.Header.Get("Content-Type"), err)
				w.WriteHeader(500)
				return
			}
			created, err = runtime.DefaultUnstructuredConverter.ToUnstructured(object)
			if err != nil {
				t.Error(err)
				w.WriteHeader(500)
				return
			}
			created["apiVersion"] = "batch/v1"
			created["kind"] = "Job"
			json.NewEncoder(w).Encode(created)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"nightly","namespace":"default","uid":"original","resourceVersion":"1"},"spec":{"schedule":"0 0 * * *","jobTemplate":{"metadata":{"labels":{"business-unit":"billing"},"annotations":{"example.com/accounting":"required"}},"spec":{"template":{"spec":{"restartPolicy":"Never","containers":[{"name":"job","image":"busybox"}]}}}}}}`)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	_, err := s.Call("review-trigger", "operation", []byte(`{"resource":"cronjobs","group":"batch","version":"v1","namespace":"default","name":"nightly","uid":"original","resourceVersion":"1","action":"trigger"}`))
	if err != nil {
		t.Fatal(err)
	}
	meta := created["metadata"].(map[string]interface{})
	labels, _ := meta["labels"].(map[string]interface{})
	annotations, _ := meta["annotations"].(map[string]interface{})
	if labels["business-unit"] != "billing" || annotations["example.com/accounting"] != "required" {
		t.Fatalf("Run now discarded jobTemplate metadata: labels=%v annotations=%v", labels, annotations)
	}
	if annotations["cronjob.kubernetes.io/instantiate"] != "manual" {
		t.Fatal("Missing manual-instantiation annotation")
	}
	if owners, ok := meta["ownerReferences"].([]interface{}); ok && len(owners) != 0 {
		t.Fatal("Manual jobs must remain independent of CronJob garbage collection")
	}
}

func TestServiceForwardSelectsTCPMapping(t *testing.T) {
	var handshakes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/portforward") {
			handshakes.Add(1)
			http.Error(w, "fixture handshake reached", 403)
			return
		}
		if strings.Contains(r.URL.Path, "/services/") {
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Service","metadata":{"name":"dns","namespace":"default","uid":"original"},"spec":{"selector":{"app":"dns"},"ports":[{"name":"udp","port":53,"protocol":"UDP","targetPort":"dns-udp"},{"name":"tcp","port":53,"protocol":"TCP","targetPort":8053}]}}`)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"dns-pod","namespace":"default","uid":"pod-uid"},"spec":{"containers":[{"name":"dns","image":"fixture","ports":[{"name":"dns-tcp","containerPort":8053,"protocol":"TCP"}]}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	handle, err := s.Forward([]byte(`{"namespace":"default","service":"dns","uid":"original","localPort":0,"remotePort":53}`))
	if handle != nil {
		handle.Close()
	}
	if handshakes.Load() == 0 {
		t.Fatalf("Valid TCP target 8053 did not reach handshake; wrong UDP mapping used: %v", err)
	}
}

func TestHelmRejectsRecreatedRelease(t *testing.T) {
	var writes atomic.Int32
	replacement := core.Secret{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: metav1.ObjectMeta{Name: "sh.helm.release.v1.billing.v1", Namespace: "default", UID: "replacement-release-uid", ResourceVersion: "2", Labels: map[string]string{"owner": "helm", "name": "billing", "version": "1", "status": "deployed"}}, Data: map[string][]byte{"release": []byte(base64.StdEncoding.EncodeToString([]byte(`{"name":"billing","namespace":"default","version":1,"info":{"status":"deployed","first_deployed":"2026-10-24T01:00:00Z"},"manifest":""}`)))}}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "GET" {
			writes.Add(1)
			http.Error(w, "Stop before fixture mutation", 403)
			return
		}
		if r.URL.Path == "/version" {
			fmt.Fprint(w, `{"gitVersion":"v1.37.1","major":"1","minor":"37"}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/secrets") {
			json.NewEncoder(w).Encode(&core.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"}, Items: []core.Secret{replacement}})
			return
		}
		if strings.Contains(r.URL.Path, "/secrets/") {
			json.NewEncoder(w).Encode(replacement)
			return
		}
		http.Error(w, "fixture unavailable", 404)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// The UI only submits the revision from the previously reviewed installation.
	// A purge/reinstall reused revision 1 but produced a different Secret UID and deployment date.
	_, err := s.helm(ctx, []byte(`{"action":"uninstall","namespace":"default","name":"billing","expectedRevision":1,"expectedRelease":{"name":"sh.helm.release.v1.billing.v1","uid":"original-release-uid","resourceVersion":"1"}}`))
	if err == nil || !strings.Contains(err.Error(), "changed after review") {
		t.Fatalf("Expected replacement rejection: %v", err)
	}
	if writes.Load() != 0 {
		t.Fatalf("Old revision-only confirmation attempted %d mutations against replacement installation; result=%v", writes.Load(), err)
	}
}

func TestStreamOpeningHasDeadline(t *testing.T) {
	for _, kind := range []string{"exec", "forward"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			entered := make(chan struct{}, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-r.Context().Done()
			}))
			s := sessionFor(t, server, nil)
			defer server.Close()
			defer s.Close()
			done := make(chan error, 1)
			go func() {
				if kind == "exec" {
					handle, err := s.Exec([]byte(`{"namespace":"default","pod":"fixture","uid":"original"}`))
					if handle != nil {
						handle.Close()
					}
					done <- err
				} else {
					handle, err := s.Forward([]byte(`{"namespace":"default","pod":"fixture","uid":"original","localPort":0,"remotePort":8080}`))
					if handle != nil {
						handle.Close()
					}
					done <- err
				}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("Fixture GET never arrived")
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("Opening returned success for a non-responsive API")
				}
				if kind == "forward" && !strings.HasPrefix(err.Error(), "Forward verify pod:") {
					t.Fatalf("Forward failure lost its original Pod verification stage: %v", err)
				}
			case <-time.After(31 * time.Second):
				s.Close()
				<-done
				t.Fatal("Opening still blocked after 31 seconds in initial Pod GET; only closing entire session cancels it")
			}
		})
	}
}

func TestCancelOpeningWithoutClosingOtherSessionOwners(t *testing.T) {
	for _, kind := range []string{"exec", "forward", "logs"} {
		t.Run(kind, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/pods/fixture") {
					entered <- struct{}{}
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[]}`)
			}))
			defer server.Close()
			s := sessionFor(t, server, nil)
			defer s.Close()
			if err := s.Prepare("opening"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				if kind == "exec" {
					h, e := s.ExecOperation("opening", []byte(`{"namespace":"default","pod":"fixture","uid":"original"}`))
					if h != nil {
						h.Close()
					}
					done <- e
				} else if kind == "forward" {
					h, e := s.ForwardOperation("opening", []byte(`{"namespace":"default","pod":"fixture","uid":"original","remotePort":8080}`))
					if h != nil {
						h.Close()
					}
					done <- e
				} else {
					h, e := s.LogsOperation("opening", []byte(`{"namespace":"default","pod":"fixture","uid":"original","container":"main"}`))
					if h != nil {
						h.Close()
					}
					done <- e
				}
			}()
			<-entered
			s.Cancel("opening")
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("Cancelled opening succeeded")
				}
			case <-time.After(time.Second):
				s.Close()
				t.Fatal("Opening cancellation did not stop preflight")
			}
			if _, err := s.Call("neighbor", "list", []byte(`{"resource":"pods","namespace":"default"}`)); err != nil {
				t.Fatalf("Cancellation closed shared session: %v", err)
			}
		})
	}
}

func TestCancelWatchOpeningWithoutClosingSession(t *testing.T) {
	entered := make(chan struct{}, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") == "true" {
			entered <- struct{}{}
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[]}`)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	defer s.Close()
	if err := s.Prepare("watch-opening"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		stream, err := s.WatchOperation("watch-opening", []byte(`{"resource":"pods","namespace":"default"}`))
		if stream != nil {
			stream.Close()
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Watch request never arrived")
	}
	s.Cancel("watch-opening")
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Cancelled watch opening succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("Cancelled watch did not release its request")
	}
	if _, err := s.Call("after-watch", "list", []byte(`{"resource":"pods","namespace":"default"}`)); err != nil {
		t.Fatalf("Watch cancellation closed the shared session: %v", err)
	}
}

func TestFileExecCancellationInterruptsUpgrade(t *testing.T) {
	for _, protocol := range []string{"websocket", "spdy"} {
		t.Run(protocol, func(t *testing.T) { fileUpgradeCancellation(t, protocol) })
	}
}

func fileUpgradeCancellation(t *testing.T, protocol string) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/exec") {
			if protocol == "spdy" && r.Method == http.MethodGet {
				http.Error(w, "WebSocket unavailable", 400)
				return
			}
			entered <- struct{}{}
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"fixture","namespace":"default","uid":"original"}}`)
	}))
	defer server.Close()
	defer close(release)
	s := sessionFor(t, server, nil)
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.fileExec(ctx, fileRequest{Namespace: "default", Pod: "fixture", UID: "original", Action: "list"}, "true", nil, io.Discard)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("Upgrade did not start")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Cancelled file exec succeeded")
		}
		if !strings.HasPrefix(err.Error(), "File list: exec stream:") {
			t.Fatalf("File failure lost its operation stage: %v", err)
		}
	case <-time.After(time.Second):
		s.Close()
		t.Fatal("File exec cancellation lost its operation context during upgrade")
	}
}

func TestExecAndForwardUpgradeCancellation(t *testing.T) {
	for _, kind := range []string{"exec", "forward"} {
		for _, protocol := range []string{"websocket", "spdy"} {
			t.Run(kind+"/"+protocol, func(t *testing.T) {
				entered, closed := make(chan struct{}, 1), make(chan struct{}, 1)
				release := make(chan struct{})
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/exec") || strings.HasSuffix(r.URL.Path, "/portforward") {
						if protocol == "spdy" && r.Method == http.MethodGet {
							http.Error(w, "WebSocket unavailable", 400)
							return
						}
						entered <- struct{}{}
						select {
						case <-r.Context().Done():
							closed <- struct{}{}
						case <-release:
						}
						return
					}
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"fixture","namespace":"default","uid":"original"}}`)
				}))
				defer server.Close()
				defer close(release)
				s := sessionFor(t, server, nil)
				defer s.Close()
				var cancel func()
				done := make(chan error, 1)
				args := []byte(`{"namespace":"default","pod":"fixture","uid":"original","remotePort":8080}`)
				if kind == "exec" {
					stream, err := s.Exec(args)
					if err != nil {
						t.Fatal(err)
					}
					defer stream.Close()
					cancel = stream.Close
					go func() { _, err := stream.Read(1); done <- err }()
				} else {
					if err := s.Prepare("upgrade"); err != nil {
						t.Fatal(err)
					}
					cancel = func() { s.Cancel("upgrade") }
					go func() {
						f, err := s.ForwardOperation("upgrade", args)
						if f != nil {
							f.Close()
						}
						done <- err
					}()
				}
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("Upgrade did not start")
				}
				cancel()
				select {
				case err := <-done:
					if err == nil {
						t.Fatal("Cancelled stream succeeded")
					}
					if kind == "forward" && (!strings.HasPrefix(err.Error(), "Forward open stream:") || !errors.Is(err, context.Canceled)) {
						t.Fatalf("Forward failure lost upgrade stage or cancellation identity: %v", err)
					}
				case <-time.After(time.Second):
					t.Fatal("Cancellation did not release opening")
				}
				select {
				case <-closed:
				case <-time.After(time.Second):
					t.Fatal("Cancelled upgrade left its connection open")
				}
			})
		}
	}
}
