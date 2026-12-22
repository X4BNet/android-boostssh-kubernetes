package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

func fixturePodRequest(t *testing.T, s *Session) streamRequest {
	t.Helper()
	pods, err := s.typed.CoreV1().Pods("boostssh-review").List(context.Background(), metav1.ListOptions{LabelSelector: "app=terminal-fixture"})
	if err != nil || len(pods.Items) != 1 {
		t.Fatalf("Fixture pod unavailable: %v", err)
	}
	pod := pods.Items[0]
	return streamRequest{Namespace: pod.Namespace, Pod: pod.Name, UID: string(pod.UID), Container: "shell"}
}

func TestLiveStreamingProtocolsAndExitStatus(t *testing.T) {
	upstream := fixtureSession(t)
	target, err := url.Parse(upstream.config.Host)
	if err != nil {
		t.Fatal(err)
	}
	tlsConfig, err := rest.TLSConfigFor(upstream.config)
	if err != nil {
		t.Fatal(err)
	}
	for _, fallback := range []bool{false, true} {
		for _, routed := range []bool{false, true} {
			t.Run(fmt.Sprintf("force-spdy-%t/tunnel-%t", fallback, routed), func(t *testing.T) {
				var websocket, spdy atomic.Int32
				proxy := httputil.NewSingleHostReverseProxy(target)
				proxy.Transport = &http.Transport{TLSClientConfig: tlsConfig, ForceAttemptHTTP2: false}
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if routed && (r.Host != "example.com:6443" || r.TLS.ServerName != "example.com") {
						t.Errorf("Tunnel changed cluster identity: authority=%q SNI=%q", r.Host, r.TLS.ServerName)
					}
					upgrade := strings.ToLower(r.Header.Get("Upgrade"))
					if upgrade == "websocket" {
						websocket.Add(1)
						if fallback {
							http.Error(w, "Fixture gateway supports SPDY only", http.StatusBadRequest)
							return
						}
					} else if upgrade != "" {
						spdy.Add(1)
					}
					// The fixture's authenticated upstream transport supplies its own credentials.
					r.Header.Del("Authorization")
					proxy.ServeHTTP(w, r)
				}))
				defer server.Close()
				var override map[string]interface{}
				if routed {
					override = map[string]interface{}{"server": "https://example.com:6443", "dialAddress": server.Listener.Addr().String()}
				}
				s := sessionFor(t, server, override)
				r := fixturePodRequest(t, upstream)
				r.Command = []string{"sh", "-c", "printf 'stdout-λ🙂'; printf 'stderr-fixture' >&2; exit 7"}
				args, _ := json.Marshal(r)
				stream, err := s.Exec(args)
				if err != nil {
					t.Fatal(err)
				}
				defer stream.Close()
				timer := time.AfterFunc(15*time.Second, stream.Close)
				defer timer.Stop()
				stream.SendEOF()
				var text bytes.Buffer
				for {
					data, readErr := stream.Read(1)
					text.Write(data)
					if readErr != nil {
						err = readErr
						break
					}
				}
				if !strings.Contains(text.String(), "stdout-λ🙂") || !strings.Contains(text.String(), "stderr-fixture") {
					t.Fatalf("Split UTF-8/stdout/stderr lost: %q, %v", text.String(), err)
				}
				if err == nil || err == io.EOF || !strings.Contains(err.Error(), "7") {
					t.Fatalf("Nonzero exit became EOF: %v", err)
				}
				if websocket.Load() != 1 || (fallback && spdy.Load() != 1) || (!fallback && spdy.Load() != 0) {
					t.Fatalf("Wrong negotiation: WebSocket=%d SPDY=%d", websocket.Load(), spdy.Load())
				}

				forwardArgs, _ := json.Marshal(map[string]any{"namespace": r.Namespace, "pod": r.Pod, "uid": r.UID, "localPort": 0, "remotePort": 8080})
				forward, err := s.Forward(forwardArgs)
				if err != nil {
					t.Fatal(err)
				}
				defer forward.Close()
				client := &http.Client{Timeout: 5 * time.Second}
				response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d", forward.Port()))
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(response.Body)
				response.Body.Close()
				if err != nil || !bytes.Contains(body, []byte("BoostSSH-forward-ok")) {
					t.Fatalf("Forward failed: %v", err)
				}
				if websocket.Load() != 2 || (fallback && spdy.Load() != 2) || (!fallback && spdy.Load() != 0) {
					t.Fatalf("Wrong forward negotiation: WebSocket=%d SPDY=%d", websocket.Load(), spdy.Load())
				}
				// File reads must not request unopened stdin channels. Writes keep
				// stdin open until the explicit transfer frame is acknowledged.
				file := fileRequest{Namespace: r.Namespace, Pod: r.Pod, UID: r.UID, Container: r.Container, Path: fmt.Sprintf("/tmp/protocol-transfer-%t", fallback)}
				defer s.fileExec(context.Background(), file, `rm -f -- "$1"`, nil, io.Discard)
				for attempt := 0; attempt < 8; attempt++ {
					payload := bytes.Repeat([]byte{0, 10, 255, 42}, 2)
					if attempt == 7 {
						payload = bytes.Repeat(payload, 32768)
					}
					args, _ := json.Marshal(file)
					upload, err := s.Upload(args)
					if err != nil {
						t.Fatal(err)
					}
					timeout := time.AfterFunc(30*time.Second, upload.Close)
					if _, err = upload.Write(payload); err != nil {
						t.Fatal(err)
					}
					upload.SendEOF()
					if _, err = readFixtureResult(upload); err != nil {
						t.Fatalf("Attempt %d: %v", attempt, err)
					}
					timeout.Stop()
					download, err := s.Download(args)
					if err != nil {
						t.Fatal(err)
					}
					actual := readFixture(t, download)
					if actual != string(payload) {
						t.Fatalf("Attempt %d lost binary bytes", attempt)
					}
				}

			})
		}
	}
}

func TestLiveStreamHalfCloseAndCancellation(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	t.Run("half-close", func(t *testing.T) {
		r.Command = []string{"sh", "-c", "cat; printf after-eof"}
		args, _ := json.Marshal(r)
		stream, err := s.Exec(args)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		payload := bytes.Repeat([]byte("λ-fixture-"), 4000)
		done := make(chan error, 1)
		go func() { _, err := stream.Write(payload); stream.SendEOF(); done <- err }()
		got := readFixture(t, stream)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got != string(payload)+"after-eof" {
			t.Fatal("Half-close lost or duplicated bytes")
		}
	})
	t.Run("blocked-write-cancel", func(t *testing.T) {
		r.Command = []string{"sleep", "30"}
		args, _ := json.Marshal(r)
		stream, err := s.Exec(args)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		done := make(chan error, 1)
		go func() {
			chunk := make([]byte, 65536)
			for {
				if _, err := stream.Write(chunk); err != nil {
					done <- err
					return
				}
			}
		}()
		select {
		case err := <-done:
			t.Fatalf("Expected blocked input, got %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		stream.Resize(100, 40)
		stream.Close()
		stream.Close()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Cancelled write succeeded")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Native writer leaked after cancellation")
		}
	})
	t.Run("attach", func(t *testing.T) {
		r.Attach = true
		r.Command = nil
		args, _ := json.Marshal(r)
		stream, err := s.Exec(args)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		timer := time.AfterFunc(12*time.Second, stream.Close)
		defer timer.Stop()
		data, err := stream.Read(4096)
		if err != nil || !bytes.Contains(data, []byte("fixture shell")) {
			t.Fatalf("Attach output: %q, %v", data, err)
		}
	})
}

func TestLiveForwardCollisionAndRelease(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	port := occupied.Addr().(*net.TCPAddr).Port
	args, _ := json.Marshal(map[string]any{"namespace": r.Namespace, "pod": r.Pod, "uid": r.UID, "localPort": port, "remotePort": 8080})
	if forward, err := s.Forward(args); err == nil {
		forward.Close()
		t.Fatal("Occupied local port was accepted")
	}
	occupied.Close()
	forward, err := s.Forward(args)
	if err != nil {
		t.Fatal(err)
	}
	forward.Close()
	forward.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		probe, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			probe.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Stopped forward still owns local socket")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
