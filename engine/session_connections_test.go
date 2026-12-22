package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const sessionCloseTestDeadline = 3 * time.Second

func TestSessionTransportOwnership(t *testing.T) {
	t.Run("idleHTTPClients", testSessionIdleTransports)
	t.Run("connectionInterleavings", testSessionConnectionInterleavings)
}

// Closed sessions must release their own pools while other sessions keep working.
func testSessionIdleTransports(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		name := "http1"
		if h2 {
			name = "http2"
		}
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			live := map[net.Conn]http.ConnState{}
			owners := map[string]string{}
			var accepted atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				owners[r.RemoteAddr] = r.Header.Get("Authorization")
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/api/v1" {
					_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"v1","resources":[{"name":"pods","singularName":"pod","namespaced":true,"kind":"Pod","verbs":["get","list"]}]}`))
					return
				}
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"sample","namespace":"default","uid":"probe-only"}}`))
			}))
			server.EnableHTTP2 = h2
			server.Config.ConnState = func(c net.Conn, state http.ConnState) {
				if state == http.StateNew {
					accepted.Add(1)
				}
				mu.Lock()
				defer mu.Unlock()
				if state == http.StateClosed || state == http.StateHijacked {
					delete(live, c)
				} else {
					live[c] = state
				}
			}
			server.StartTLS()
			defer server.Close()
			sessions := make([]*Session, 0, 3)
			defer func() {
				for _, s := range sessions {
					s.Close()
				}
			}()
			for i := 0; i < 3; i++ {
				config, _ := json.Marshal(map[string]any{"server": server.URL, "insecure": true, "token": fmt.Sprintf("owner-%d", i)})
				s, err := Open(config)
				if err != nil {
					t.Fatal(err)
				}
				sessions = append(sessions, s)
				if _, err = s.Call("probe-get", "get", []byte(`{"resource":"pods","version":"v1","namespace":"default","name":"sample"}`)); err != nil {
					t.Fatal(err)
				}
				discovery, err := s.scopedDiscovery(s.ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = discovery.ServerResourcesForGroupVersion("v1"); err != nil {
					t.Fatal(err)
				}
			}
			count := func() (int, int) {
				mu.Lock()
				defer mu.Unlock()
				idle := 0
				for _, state := range live {
					if state == http.StateIdle {
						idle++
					}
				}
				return len(live), idle
			}
			before, idle := count()
			t.Logf("before Close: retainedSessions=%d serverConnections=%d idle=%d", len(sessions), before, idle)
			if before < 3 || idle < 3 {
				t.Fatal("Control did not create actual idle HTTP connections")
			}
			byOwner := func() map[string]int {
				mu.Lock()
				defer mu.Unlock()
				counts := map[string]int{}
				for conn := range live {
					counts[owners[conn.RemoteAddr().String()]]++
				}
				return counts
			}
			initialOwners := byOwner()
			for i := range sessions {
				if initialOwners[fmt.Sprintf("Bearer owner-%d", i)] == 0 {
					t.Fatal("Control did not observe a connection for every session")
				}
			}
			beforeAccepted := accepted.Load()
			sessions[0].Close()
			deadline := time.Now().Add(sessionCloseTestDeadline)
			for byOwner()["Bearer owner-0"] != 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			afterFirst := byOwner()
			if afterFirst["Bearer owner-0"] != 0 {
				t.Fatal("Closed session retained idle connections")
			}
			for i := 1; i < len(sessions); i++ {
				owner := fmt.Sprintf("Bearer owner-%d", i)
				if afterFirst[owner] != initialOwners[owner] {
					t.Fatal("Closing one session released another session's connection")
				}
				if _, err := sessions[i].Call("still-live", "get", []byte(`{"resource":"pods","version":"v1","namespace":"default","name":"sample"}`)); err != nil {
					t.Fatal(err)
				}
			}
			if accepted.Load() != beforeAccepted {
				t.Fatal("Unrelated sessions needed replacement connections after peer Close")
			}
			for _, s := range sessions {
				s.Close()
				s.Close()
			}
			deadline = time.Now().Add(sessionCloseTestDeadline)
			for time.Now().Before(deadline) {
				n, _ := count()
				if n == 0 {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			after, idle := count()
			t.Errorf("explicit Session.Close retained %d server connections (%d idle) after three sessions and their scoped discovery clients closed; no GC requested", after, idle)
		})
	}
}

type observedCloseConn struct {
	net.Conn
	closes  atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (c *observedCloseConn) Close() error {
	c.closes.Add(1)
	if c.entered != nil {
		close(c.entered)
		<-c.release
	}
	return c.Conn.Close()
}
func awaitSessionEvent(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(sessionCloseTestDeadline):
		t.Fatal("Timed out waiting for " + what)
	}
}

func testSessionConnectionInterleavings(t *testing.T) {
	t.Run("lateSuccessfulDialCannotOutliveClose", func(t *testing.T) {
		left, right := net.Pipe()
		defer right.Close()
		raw := &observedCloseConn{Conn: left}
		var calls atomic.Int32
		entered, cancelSeen, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		defer unblock()
		owner := newSessionConnections(func(ctx context.Context, _, _ string) (net.Conn, error) {
			calls.Add(1)
			close(entered)
			<-ctx.Done()
			close(cancelSeen)
			<-release
			return raw, nil
		})
		dialDone, closeDone := make(chan struct{}), make(chan struct{})
		var result net.Conn
		var dialError error
		go func() {
			defer close(dialDone)
			result, dialError = owner.DialContext(context.Background(), "tcp", "probe")
		}()
		awaitSessionEvent(t, entered, "admitted dial")
		go func() { defer close(closeDone); owner.Close() }()
		awaitSessionEvent(t, cancelSeen, "dial cancellation")
		select {
		case <-closeDone:
			t.Fatal("Owner Close returned before admitted dial cleaned up")
		default:
		}
		unblock()
		awaitSessionEvent(t, dialDone, "late dial cleanup")
		awaitSessionEvent(t, closeDone, "owner completion")
		if result != nil || !errors.Is(dialError, context.Canceled) || raw.closes.Load() != 1 {
			t.Fatalf("late dial result=%v err=%v closes=%d", result, dialError, raw.closes.Load())
		}
		if _, err := owner.DialContext(context.Background(), "tcp", "probe"); !errors.Is(err, context.Canceled) || calls.Load() != 1 {
			t.Fatalf("Closed owner admitted another network dial: err=%v calls=%d", err, calls.Load())
		}
		owner.Close()
	})
	t.Run("inFlightConnectionCloseRemainsOwned", func(t *testing.T) {
		left, right := net.Pipe()
		defer right.Close()
		raw := &observedCloseConn{Conn: left, entered: make(chan struct{}), release: make(chan struct{})}
		var once sync.Once
		unblock := func() { once.Do(func() { close(raw.release) }) }
		defer unblock()
		owner := newSessionConnections(func(context.Context, string, string) (net.Conn, error) { return raw, nil })
		conn, err := owner.DialContext(context.Background(), "tcp", "probe")
		if err != nil {
			t.Fatal(err)
		}
		connDone, ownerDone := make(chan struct{}), make(chan struct{})
		go func() { defer close(connDone); _ = conn.Close() }()
		awaitSessionEvent(t, raw.entered, "underlying close start")
		go func() { defer close(ownerDone); owner.Close() }()
		awaitSessionEvent(t, owner.ctx.Done(), "owner cancellation")
		select {
		case <-ownerDone:
			t.Fatal("Owner Close observed premature registration removal")
		default:
		}
		unblock()
		awaitSessionEvent(t, connDone, "underlying close finish")
		awaitSessionEvent(t, ownerDone, "owner completion")
		_ = conn.Close()
		owner.Close()
		if raw.closes.Load() != 1 {
			t.Fatalf("Underlying connection closed%d times", raw.closes.Load())
		}
	})
	t.Run("separateOwnersKeepIndependentConnections", func(t *testing.T) {
		a, peerA := net.Pipe()
		b, peerB := net.Pipe()
		defer peerA.Close()
		defer peerB.Close()
		rawA, rawB := &observedCloseConn{Conn: a}, &observedCloseConn{Conn: b}
		ownerA := newSessionConnections(func(context.Context, string, string) (net.Conn, error) { return rawA, nil })
		ownerB := newSessionConnections(func(context.Context, string, string) (net.Conn, error) { return rawB, nil })
		connA, err := ownerA.DialContext(context.Background(), "tcp", "probe")
		if err != nil {
			t.Fatal(err)
		}
		connB, err := ownerB.DialContext(context.Background(), "tcp", "probe")
		if err != nil {
			t.Fatal(err)
		}
		ownerA.Close()
		if rawA.closes.Load() != 1 || rawB.closes.Load() != 0 {
			t.Fatal("Closing one owner closed another owner's socket")
		}
		_ = connB.SetWriteDeadline(time.Now().Add(time.Second))
		read := make(chan struct{})
		go func() { defer close(read); buf := make([]byte, 1); _, _ = peerB.Read(buf) }()
		if _, err = connB.Write([]byte{42}); err != nil {
			t.Fatal(err)
		}
		awaitSessionEvent(t, read, "independent live socket write")
		ownerB.Close()
		_ = connA.Close()
		_ = connB.Close()
		if rawA.closes.Load() != 1 || rawB.closes.Load() != 1 {
			t.Fatal("Independent exactly-once release failed")
		}
	})
}
