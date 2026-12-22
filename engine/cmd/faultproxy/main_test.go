package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeletePreviewsAreForwardedWithoutBeingTracked(t *testing.T) {
	for _, body := range []string{`{"dryRun":["All"],"preconditions":{"uid":"fixture"}}`,
		`{"preconditions":{"uid":"fixture"}}`} {
		request := httptest.NewRequest(http.MethodDelete,
			"/api/v1/namespaces/boostssh-review/configmaps/boostssh-interrupted-delete",
			strings.NewReader(body))
		if !matches(request, "delete") {
			t.Fatal("test must target the mutation fixture")
		}
		preview, err := deletePreview(httptest.NewRecorder(), request)
		if err != nil || preview != strings.Contains(body, "dryRun") {
			t.Fatalf("unexpected dry-run classification: %v, %v", preview, err)
		}
		forwarded, err := io.ReadAll(request.Body)
		if err != nil || string(forwarded) != body {
			t.Fatalf("changed forwarded options: %s, %v", forwarded, err)
		}
	}
}

func TestFinishDrainsTheWithheldCommittedHandler(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	commands, control := io.Pipe()
	defer commands.Close()
	defer control.Close()
	committed, handlerDone := make(chan struct{}), make(chan struct{})
	var commits atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		commits.Add(1)
		close(committed)
		<-r.Context().Done()
		close(handlerDone)
	})
	finished := make(chan error, 1)
	go func() { finished <- serveAndDrain(listener, handler, commands) }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, "DELETE", "http://"+listener.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, _ := http.DefaultClient.Do(request)
		if response != nil {
			response.Body.Close()
		}
	}()
	select {
	case <-committed:
	case <-time.After(3 * time.Second):
		t.Fatal("No real commit")
	}
	if _, err := io.WriteString(control, "finish\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		t.Fatalf("Returned before withheld handler drained: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("Shutdown did not finish")
	}
	select {
	case <-handlerDone:
	default:
		t.Fatal("Shutdown returned before handler finished")
	}
	select {
	case <-clientDone:
	case <-time.After(time.Second):
		t.Fatal("Client did not close")
	}
	if commits.Load() != 1 {
		t.Fatalf("Commits=%d", commits.Load())
	}
}

func TestInvalidOrMissingFinishCannotCloseSuccessfully(t *testing.T) {
	for _, command := range []string{"", "unknown\n", strings.Repeat("x", 65) + "\n"} {
		t.Run(command, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			if err := serveAndDrain(listener, http.NotFoundHandler(), strings.NewReader(command)); err == nil {
				t.Fatal("Invalid finish command accepted")
			}
		})
	}
}
