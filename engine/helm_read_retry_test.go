package kubernetes

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type helmRetryRoundTripper func(*http.Request) (*http.Response, error)

func (f helmRetryRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func helmDialTimeout() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}
}

func TestHelmReadRecoversOneDialTimeoutWithVerifiedTLS(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			requests := make(chan *http.Request, 1)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.Clone(context.Background())
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			base := server.Client().Transport.(*http.Transport).Clone()
			defer base.CloseIdleConnections()
			var dials atomic.Int32
			base.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				if dials.Add(1) == 1 {
					return nil, helmDialTimeout()
				}
				return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, address)
			}
			request, _ := http.NewRequest(method, server.URL+"/api/v1/namespaces/fixture/configmaps/chart", nil)
			request.Header.Set("Authorization", "Bearer fixture-only")
			response, err := (helmReadRetryTransport{base: base}).RoundTrip(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			got := <-requests
			if dials.Load() != 2 || response.StatusCode != http.StatusOK || got.TLS == nil ||
				got.Method != method || got.Host != strings.TrimPrefix(server.URL, "https://") ||
				got.URL.Path != request.URL.Path || got.Header.Get("Authorization") != "Bearer fixture-only" {
				t.Fatal("Read retry must preserve verified TLS, target, method and credentials")
			}
		})
	}
}

func TestHelmReadRetryNeverReplaysMutationsOrUpgradeStreams(t *testing.T) {
	for _, test := range []struct{ name, method, body, upgrade string }{
		{"create", "POST", "fixture", ""}, {"replace", "PUT", "fixture", ""},
		{"apply", "PATCH", "fixture", ""}, {"delete", "DELETE", "", ""},
		{"read-body", "GET", "fixture", ""}, {"exec-upgrade", "GET", "", "websocket"},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			base := helmRetryRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Body != nil {
					r.Body.Close()
				}
				return nil, helmDialTimeout()
			})
			var body io.Reader
			if test.body != "" {
				body = strings.NewReader(test.body)
			}
			request, _ := http.NewRequest(test.method, "https://fixture.invalid/resource", body)
			if test.upgrade != "" {
				request.Header.Set("Upgrade", test.upgrade)
				request.Header.Set("Connection", "Upgrade")
			}
			if _, err := (helmReadRetryTransport{base: base}).RoundTrip(request); err == nil || calls != 1 {
				t.Fatalf("%s must fail without replay; attempts=%d", test.name, calls)
			}
		})
	}
}

func TestHelmReadRetryIsBoundedAndHonorsCancellationAndDenials(t *testing.T) {
	t.Run("persistent-timeout", func(t *testing.T) {
		calls := 0
		base := helmRetryRoundTripper(func(*http.Request) (*http.Response, error) {
			calls++
			return nil, helmDialTimeout()
		})
		request, _ := http.NewRequest(http.MethodGet, "https://fixture.invalid/resource", nil)
		if _, err := (helmReadRetryTransport{base: base}).RoundTrip(request); err == nil || calls != 2 {
			t.Fatalf("Persistent dial failure must stop after two attempts; attempts=%d", calls)
		}
	})
	t.Run("cancel-backoff", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		calls := 0
		base := helmRetryRoundTripper(func(*http.Request) (*http.Response, error) {
			calls++
			return nil, helmDialTimeout()
		})
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://fixture.invalid/resource", nil)
		if _, err := (helmReadRetryTransport{base: base}).RoundTrip(request); !errors.Is(err, context.DeadlineExceeded) || calls != 1 {
			t.Fatalf("Cancellation must interrupt backoff; attempts=%d, error=%v", calls, err)
		}
	})
	t.Run("authorization-denied", func(t *testing.T) {
		calls := 0
		base := helmRetryRoundTripper(func(*http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
		})
		request, _ := http.NewRequest(http.MethodGet, "https://fixture.invalid/resource", nil)
		response, err := (helmReadRetryTransport{base: base}).RoundTrip(request)
		if err != nil || calls != 1 || response.StatusCode != http.StatusForbidden {
			t.Fatal("Authorization responses must remain authoritative")
		}
	})
	t.Run("untrusted-certificate", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("An untrusted endpoint must not receive the request")
		}))
		defer server.Close()
		base := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
		defer base.CloseIdleConnections()
		var dials atomic.Int32
		base.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, address)
		}
		request, _ := http.NewRequest(http.MethodGet, server.URL, nil)
		if _, err := (helmReadRetryTransport{base: base}).RoundTrip(request); err == nil || dials.Load() != 1 {
			t.Fatalf("TLS verification failure must not be retried or bypassed; dials=%d", dials.Load())
		}
	})
}
