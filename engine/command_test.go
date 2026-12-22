package kubernetes

import (
	"bytes"
	"sync"
	"testing"
)

func TestCommandOutputDrainsWithBoundedConcurrentCapture(t *testing.T) {
	var output commandOutput
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < 100; j++ {
				chunk := bytes.Repeat([]byte("x"), 4096)
				if n, err := output.Write(chunk); err != nil || n != len(chunk) {
					t.Errorf("Did not drain: %d %v", n, err)
				}
			}
		}()
	}
	workers.Wait()
	text, truncated := output.snapshot()
	if len(text) != 128*1024 || !truncated {
		t.Fatalf("Incorrect bound: %d %v", len(text), truncated)
	}
}
