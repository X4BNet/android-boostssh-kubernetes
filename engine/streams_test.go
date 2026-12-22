package kubernetes

import (
	"k8s.io/client-go/tools/remotecommand"
	"testing"
)

func TestResizeCoalescesToLatestDimensions(t *testing.T) {
	stream := &Stream{resize: make(chan remotecommand.TerminalSize, 1)}
	stream.Resize(80, 24)
	stream.Resize(110, 40)
	stream.Resize(55, 12)
	value := <-stream.resize
	if value.Width != 55 || value.Height != 12 {
		t.Fatalf("Stale size after keyboard/rotation: %v", value)
	}
	stream.Resize(65536, 40)
	if len(stream.resize) != 0 {
		t.Fatal("Overflowing dimensions accepted")
	}
}
