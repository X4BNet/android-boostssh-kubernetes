package kubernetes

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type chartDownloadTransport func(*http.Request) (*http.Response, error)

func (f chartDownloadTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type chartCancellationBody struct {
	io.Reader
	cancel context.CancelFunc
	closed bool
}

func (b *chartCancellationBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		b.cancel()
	}
	return n, err
}

func (b *chartCancellationBody) Close() error { b.closed = true; return nil }

func TestChartDownloadCancellationCannotBecomeSuccessfulEOF(t *testing.T) {
	for _, tc := range []struct {
		name, payload string
		cancelHeaders bool
	}{
		{name: "headers", payload: "partial-chart", cancelHeaders: true},
		{name: "empty EOF"},
		{name: "body EOF", payload: "partial-chart"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			body := &chartCancellationBody{Reader: strings.NewReader(tc.payload), cancel: cancel}
			transport := chartDownloadTransport(func(r *http.Request) (*http.Response, error) {
				if tc.cancelHeaders {
					cancel()
				}
				return &http.Response{StatusCode: http.StatusOK, Body: body, ContentLength: -1}, nil
			})
			data, err := downloadChartHTTPS(ctx, "https://fixture.invalid/chart", "fixture.invalid", "", "", 1024, transport)
			if !errors.Is(err, context.Canceled) || len(data) != 0 {
				t.Fatalf("Cancelled chart returned %q with %v", data, err)
			}
			if !body.closed {
				t.Fatal("Cancelled response body was not closed")
			}
		})
	}
}

func TestRegistryDownloadsCannotBufferUnboundedChunkedBodies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		w.Write([]byte(strings.Repeat("x", 32)))
	}))
	defer server.Close()
	client := http.Client{Transport: boundedChartTransport{base: http.DefaultTransport, limit: 16}}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err == nil || len(data) != 16 {
		t.Fatalf("Unbounded registry body: %d bytes, %v", len(data), err)
	}
}

func TestPrivateChartAuthenticationAndCancellation(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "fixture" || password != "test-only-password" {
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte("test-only-password must not enter errors"))
			return
		}
		if r.URL.Path == "/blocked" {
			close(started)
			<-r.Context().Done()
			return
		}
		w.Write([]byte("verified-private-chart"))
	}))
	defer server.Close()
	u, _ := chartURL(server.URL)
	for _, password := range []string{"wrong", "test-only-password"} {
		data, err := downloadChartHTTPS(context.Background(), server.URL, u.Host, "fixture", password, 1024, server.Client().Transport)
		if password == "wrong" {
			if err == nil || !strings.Contains(err.Error(), "401") || strings.Contains(err.Error(), "password") {
				t.Fatalf("Unsafe authentication failure: %v", err)
			}
		} else if err != nil || string(data) != "verified-private-chart" {
			t.Fatalf("Private chart failed: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := downloadChartHTTPS(ctx, server.URL+"/blocked", u.Host, "fixture", "test-only-password", 1024, server.Client().Transport)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("Request did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Cancellation lost: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Cancelled download retained its connection")
	}
}

func TestChartDownloadsRejectDowngradeAndLimitBodies(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "http://127.0.0.1/forbidden", 302)
			return
		}
		w.Write([]byte(strings.Repeat("x", 32)))
	}))
	defer server.Close()
	u, _ := chartURL(server.URL)
	for _, path := range []string{"/redirect", "/large"} {
		if _, e := downloadChartHTTPS(context.Background(), server.URL+path, u.Host, "fixture", "placeholder", 16, server.Client().Transport); e == nil {
			t.Fatalf("Unsafe download accepted: %s", path)
		}
	}
	if _, e := chartURL("https://user:password@example.invalid/chart.tgz"); e == nil {
		t.Fatal("URL credentials accepted")
	}
}

func TestChartRedirectDoesNotForwardRepositoryCredentials(t *testing.T) {
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("Repository credentials leaked")
		}
		w.Write([]byte("chart"))
	}))
	defer target.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			t.Error("Repository credentials missing")
		}
		http.Redirect(w, r, target.URL, 302)
	}))
	defer server.Close()
	u, _ := chartURL(server.URL)
	if _, e := downloadChartHTTPS(context.Background(), server.URL, u.Host, "fixture", "placeholder", 64, server.Client().Transport); e != nil {
		t.Fatal(e)
	}
}
