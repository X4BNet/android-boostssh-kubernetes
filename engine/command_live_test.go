package kubernetes

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

func TestLiveCommandCancellationKeepsUnknownOutcomeAndNeverReplays(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	path := fmt.Sprintf("/tmp/boostssh-command-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		s.fileExec(context.Background(), fileRequest{Namespace: r.Namespace, Pod: r.Pod, Container: r.Container, UID: r.UID, Path: path}, `rm -f -- "$1"`, nil, io.Discard)
	})
	r.Command = []string{"sh", "-c", `printf x >> "$1"; sleep 3`, "boostssh", path}
	data, _ := json.Marshal(r)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	value, err := s.command(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	if result := value.(map[string]interface{}); result["state"] != "unknown" || result["exitCode"] != nil {
		t.Fatalf("Cancellation claimed an exit: %v", result)
	}
	r.Command = []string{"cat", path}
	var read struct{ Stdout string }
	if err = json.Unmarshal(callFixture(t, s, "command", r), &read); err != nil {
		t.Fatal(err)
	}
	if read.Stdout != "x" {
		t.Fatalf("Execution replayed or did not start: %q", read.Stdout)
	}
}

func TestLiveCommandSeparatesOutputAndExitStatus(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	r.Command = []string{"sh", "-c", "printf command-stdout; printf command-stderr >&2; exit 7"}
	var result struct {
		Stdout, Stderr, State string
		ExitCode              int
	}
	if err := json.Unmarshal(callFixture(t, s, "command", r), &result); err != nil {
		t.Fatal(err)
	}
	if result.Stdout != "command-stdout" || result.Stderr != "command-stderr" || result.ExitCode != 7 || result.State != "completed" {
		t.Fatalf("Incorrect result: %+v", result)
	}
	r.Command = []string{"true"}
	if err := json.Unmarshal(callFixture(t, s, "command", r), &result); err != nil {
		t.Fatal(err)
	}
	if result.ExitCode != 0 || result.State != "completed" {
		t.Fatalf("Incorrect successful exit: %+v", result)
	}
}

func TestLiveCommandRejectsReplacedPodAndInteractiveModes(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	r.Command = []string{"true"}
	r.UID = "replaced"
	data, _ := json.Marshal(r)
	if _, err := s.Call("wrong-pod-command", "command", data); err == nil || !strings.Contains(err.Error(), "identity changed") {
		t.Fatalf("Replaced pod executed: %v", err)
	}
	r.TTY = true
	data, _ = json.Marshal(r)
	if _, err := s.Call("tty-command", "command", data); err == nil {
		t.Fatal("Interactive command accepted")
	}
}

func TestLiveLogsSinceTimeOmitsOlderOutput(t *testing.T) {
	s := fixtureSession(t)
	r := fixturePodRequest(t, s)
	r.Timestamps = true
	r.Follow = false
	r.SinceTime = time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339Nano)
	data, _ := json.Marshal(r)
	stream, err := s.Logs(data)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if got := readFixture(t, stream); got != "" {
		t.Fatalf("Returned pre-checkpoint logs: %.100s", got)
	}
	r.SinceTime = "invalid"
	data, _ = json.Marshal(r)
	if _, err = s.Logs(data); err == nil {
		t.Fatal("Invalid checkpoint accepted")
	}
}
