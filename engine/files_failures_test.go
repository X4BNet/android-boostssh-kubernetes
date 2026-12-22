package kubernetes

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFileFramesKeepInputOpenUntilRemoteAcknowledgement(t *testing.T) {
	for _, size := range []int{0, 8, 32768, 32769, 1024 * 1024} {
		payload := bytes.Repeat([]byte{0, 10, 13, 255}, size/4)
		payload = append(payload, bytes.Repeat([]byte{'x'}, size-len(payload))...)
		ctx, cancel := context.WithCancel(context.Background())
		input := &framedFileInput{ctx: ctx, input: bytes.NewReader(payload)}
		reader := bufio.NewReader(input)
		var actual bytes.Buffer
		for {
			frame, err := reader.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if frame == "0\n" {
				break
			}
			length, err := strconv.Atoi(strings.TrimSpace(frame))
			if err != nil || length < 1 || length > 32768 {
				t.Fatalf("Invalid frame length %q", frame)
			}
			data := make([]byte, length)
			if _, err := io.ReadFull(reader, data); err != nil {
				t.Fatal(err)
			}
			actual.Write(data)
		}
		if !bytes.Equal(payload, actual.Bytes()) {
			t.Fatal("Binary frame corruption")
		}
		done := make(chan error, 1)
		go func() { _, err := reader.ReadByte(); done <- err }()
		select {
		case err := <-done:
			t.Fatalf("Transport half-closed before acknowledgement: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		cancel()
		select {
		case err := <-done:
			if err != context.Canceled {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Cancelled input leaked")
		}
	}
}

func TestTransferDigestRequiresActualInputEOF(t *testing.T) {
	payload := []byte("transferred content")
	digest := newTransferDigest()
	reader := verifiedInput{bytes.NewReader(payload), digest}
	data := make([]byte, len(payload))
	reader.Read(data)
	if _, complete := digest.value(); complete {
		t.Fatal("Reading last data is not acknowledgement of EOF")
	}
	reader.Read(data)
	actual, complete := digest.value()
	expected := sha256.Sum256(payload)
	if !complete || actual != hex.EncodeToString(expected[:]) {
		t.Fatal("Digest did not cover exact input")
	}
}

type zeroReader struct{}

func (zeroReader) Read(data []byte) (int, error) { clear(data); return len(data), nil }

func TestFileOutputCopyCannotBypassMemoryLimit(t *testing.T) {
	var buffer limitedBuffer
	written, err := io.Copy(&buffer, io.LimitReader(zeroReader{}, 8*1024*1024+100))
	if err == nil || written > 8*1024*1024 || buffer.Len() > 8*1024*1024 || !buffer.Exceeded() {
		t.Fatalf("io.Copy bypassed bounded writer: bytes=%d size=%d error=%v", written, buffer.Len(), err)
	}
}

func TestFileOutputSnapshotsRemainSafeDuringCancellation(t *testing.T) {
	var buffer limitedBuffer
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		for i := 0; i < 1000; i++ {
			buffer.Write([]byte("late stderr"))
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 1000; i++ {
			buffer.Len()
			buffer.String()
			buffer.Bytes()
			buffer.Exceeded()
		}
	}()
	workers.Wait()
	snapshot := buffer.Bytes()
	buffer.Write([]byte("after snapshot"))
	if len(snapshot) != 11000 || buffer.Len() != 11000+len("after snapshot") {
		t.Fatal("Snapshot aliases mutable output")
	}
}
