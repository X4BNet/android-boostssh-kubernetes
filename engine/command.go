package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
)

// Command results stay in memory. A transport error is an unknown remote outcome,
// never a successful exit, and the engine does not retry an execution.
type commandOutput struct {
	mu        sync.Mutex
	data      []byte
	truncated bool
}

func (b *commandOutput) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	space := 128*1024 - len(b.data)
	if n > space {
		b.truncated = true
		p = p[:space]
	}
	b.data = append(b.data, p...)
	return n, nil // Keep draining the stream so the exit channel can finish.
}
func (b *commandOutput) snapshot() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.data), b.truncated
}
func (s *Session) command(ctx context.Context, arguments []byte) (interface{}, error) {
	var r streamRequest
	if err := json.Unmarshal(arguments, &r); err != nil {
		return nil, err
	}
	if len(r.Command) == 0 || r.Command[0] == "" || r.Attach || r.TTY {
		return nil, errors.New("Choose an executable for a non-interactive command")
	}
	if err := s.checkPod(ctx, r); err != nil {
		return nil, err
	}
	executor, err := s.executorContext(r, false, ctx, nil)
	if err != nil {
		return nil, err
	}
	var stdout, stderr commandOutput
	started := time.Now()
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr})
	out, outTruncated := stdout.snapshot()
	diagnostic, errTruncated := stderr.snapshot()
	result := map[string]interface{}{"stdout": out, "stderr": diagnostic, "durationMillis": time.Since(started).Milliseconds(), "truncated": outTruncated || errTruncated}
	var exit utilexec.ExitError
	switch {
	case err == nil:
		result["state"] = "completed"
		result["exitCode"] = 0
	case errors.As(err, &exit):
		result["state"] = "completed"
		result["exitCode"] = exit.ExitStatus()
	default:
		result["state"] = "unknown"
		result["error"] = "Connection ended; remote outcome is unknown. Refresh before retrying."
	}
	return result, nil
}
