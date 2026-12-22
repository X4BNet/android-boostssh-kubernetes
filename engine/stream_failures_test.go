package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/streaming/pkg/httpstream"
)

func TestExecRequestsOnlyChannelsTheClientOpens(t *testing.T) {
	for _, stdin := range []bool{false, true} {
		for _, attach := range []bool{false, true} {
			t.Run(fmt.Sprintf("stdin-%t/attach-%t", stdin, attach), func(t *testing.T) {
				requests := make(chan bool, 2)
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests <- r.URL.Query().Get("stdin") == "true"
					http.Error(w, "Fixture authorization denied", http.StatusForbidden)
				}))
				defer server.Close()
				s := sessionFor(t, server, nil)
				executor, err := s.executor(streamRequest{Namespace: "default", Pod: "fixture", Attach: attach}, stdin)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				var input io.Reader
				if stdin {
					input = strings.NewReader("fixture")
				}
				if executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: input, Stdout: io.Discard, Stderr: io.Discard}) == nil {
					t.Fatal("Expected handshake rejection")
				}
				if got := <-requests; got != stdin {
					t.Fatalf("Requested stdin=%t, but client opens stdin=%t", got, stdin)
				}
			})
		}
	}
}

// Exercise the real client-go handshake, not only the fallback predicate. A
// second attempt on an authorization failure can bypass a proxy's method policy.
func TestStreamingAuthorizationDoesNotFallback(t *testing.T) {
	for _, status := range []int{401, 403} {
		for _, structured := range []bool{false, true} {
			for _, attach := range []bool{false, true} {
				t.Run(fmt.Sprintf("status-%d/json-%t/attach-%t", status, structured, attach), func(t *testing.T) {
					var upgrades atomic.Int32
					server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						if strings.Contains(r.URL.Path, "/exec") || strings.Contains(r.URL.Path, "/attach") {
							upgrades.Add(1)
							w.WriteHeader(status)
							if structured {
								json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": status, "reason": http.StatusText(status)})
							} else {
								fmt.Fprint(w, http.StatusText(status))
							}
							return
						}
						fmt.Fprint(w, `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"fixture","namespace":"default","uid":"original"}}`)
					}))
					defer server.Close()
					s := sessionFor(t, server, nil)
					args, _ := json.Marshal(streamRequest{Namespace: "default", Pod: "fixture", UID: "original", Command: []string{"sh"}, Attach: attach})
					stream, err := s.Exec(args)
					if err != nil {
						t.Fatal(err)
					}
					defer stream.Close()
					deadline := time.AfterFunc(5*time.Second, stream.Close)
					defer deadline.Stop()
					stream.SendEOF()
					if _, err := stream.Read(1024); err == nil || err == io.EOF {
						t.Fatalf("Authorization error lost: %v", err)
					}
					if got := upgrades.Load(); got != 1 {
						t.Fatalf("Authorization rejection caused %d handshake attempts, want 1", got)
					}
				})
			}
		}
	}
}

func TestStreamingFallbackPreservesProtocolCompatibility(t *testing.T) {
	if !httpstreamFallback(&httpstream.UpgradeFailureError{Cause: errors.New("websocket: bad handshake (400 Bad Request)")}) {
		t.Fatal("Unsupported WebSocket must allow SPDY")
	}
	if !httpstreamFallback(errors.New("proxy: unknown scheme: https")) {
		t.Fatal("HTTPS proxy fallback lost")
	}
	if httpstreamFallback(context.Canceled) || httpstreamFallback(io.EOF) {
		t.Fatal("Commands must not restart after cancellation or a dropped established connection")
	}
}

func TestStreamConcurrentCloseUnblocksBothDirections(t *testing.T) {
	reader, writer := io.Pipe()
	inputReader, inputWriter := io.Pipe()
	defer inputReader.Close()
	var cancellations atomic.Int32
	stream := &Stream{read: reader, write: writer, input: inputWriter, cancel: func() { cancellations.Add(1) }}
	done := make(chan error, 2)
	go func() { _, err := stream.Read(1); done <- err }()
	go func() { _, err := stream.Write([]byte("blocked")); done <- err }()
	var closing sync.WaitGroup
	for i := 0; i < 20; i++ {
		closing.Add(1)
		go func() { defer closing.Done(); stream.Resize(80, 24); stream.SendEOF(); stream.Close() }()
	}
	closing.Wait()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Blocked operation unexpectedly succeeded")
			}
		case <-time.After(time.Second):
			t.Fatal("Close left a blocked reader/writer")
		}
	}
	if cancellations.Load() != 1 {
		t.Fatal("Stream cancelled more than once")
	}
}

func TestCommittedPatchWithLostResponseIsNotReplayed(t *testing.T) {
	var writes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "PATCH" {
			writes.Add(1)
			io.Copy(io.Discard, r.Body)
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			connection.Close() // Server committed; client cannot know the outcome.
			return
		}
		fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"fixture","namespace":"default","uid":"original","resourceVersion":"1"}}`)
	}))
	defer server.Close()
	s := sessionFor(t, server, nil)
	_, err := s.Call("lost-response", "patch", []byte(`{"resource":"configmaps","namespace":"default","name":"fixture","uid":"original","resourceVersion":"1","patch":{"data":{"value":"committed"}}}`))
	if err == nil {
		t.Fatal("Lost response must remain an unknown outcome")
	}
	if writes.Load() != 1 {
		t.Fatalf("Committed mutation sent %d times", writes.Load())
	}
}
