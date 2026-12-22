package kubernetes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLiveLargeTransferIntegrityAndUnavailableFileOperations(t *testing.T) {
	s := fixtureSession(t)
	pod := fixturePodRequest(t, s)
	r := fileRequest{Namespace: pod.Namespace, Pod: pod.Pod, UID: pod.UID, Container: pod.Container,
		Path: fmt.Sprintf("/tmp/boostssh-large-%d", time.Now().UnixNano())}
	// Later checks reuse r for another pod and path. Cleanup owns this upload.
	uploadedFile := r
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.fileExec(ctx, uploadedFile, `rm -f -- "$1"`, nil, io.Discard); err != nil {
			t.Errorf("Cleanup uploaded fixture file: %v", err)
		}
	})
	if err := s.fileExec(context.Background(), r, `printf original > "$1"`, nil, io.Discard); err != nil {
		t.Fatal(err)
	}
	args, _ := json.Marshal(r)
	upload, err := s.Upload(args)
	if err != nil {
		t.Fatal(err)
	}
	defer upload.Close()
	uploadDeadline := time.AfterFunc(120*time.Second, upload.Close)
	defer uploadDeadline.Stop()
	chunk := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	want := sha256.New()
	for i := 0; i < 320; i++ {
		want.Write(chunk)
	}
	// Exceeds the editor cap; streaming must remain usable without one giant buffer.
	for i := 0; i < 320; i++ {
		if _, err := upload.Write(chunk); err != nil {
			t.Fatalf("Upload failed at chunk %d: %v", i, err)
		}
	}
	upload.SendEOF()
	if _, err := upload.Read(65536); err != io.EOF {
		t.Fatal(err)
	}
	download, err := s.Download(args)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Close()
	deadline := time.AfterFunc(30*time.Second, download.Close)
	defer deadline.Stop()
	got := sha256.New()
	size := 0
	for {
		data, err := download.Read(65536)
		got.Write(data)
		size += len(data)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if size != 20*1024*1024 || !bytes.Equal(want.Sum(nil), got.Sum(nil)) {
		t.Fatalf("Streaming transfer truncated or corrupted: %d bytes", size)
	}
	r.Action = "read"
	args, _ = json.Marshal(r)
	if _, err := s.Call("bounded-file-preview", "files", args); err == nil || !strings.Contains(err.Error(), "8 MiB") {
		t.Fatalf("Oversized preview must explain download alternative: %v", err)
	}
	// Force a wrong expected checksum before the atomic rename, independently of network timing.
	if err := s.fileWriteExec(context.Background(), r, atomicFileWrite(strings.Repeat("0", 64)), strings.NewReader("tampered"), io.Discard); err == nil || !strings.Contains(err.Error(), "integrity check failed") {
		t.Fatalf("Corrupt staged upload accepted: %v", err)
	}
	r.Action = "write"
	r.Path = "/proc/boostssh-unwritable"
	r.Data = "Zml4dHVyZQ=="
	args, _ = json.Marshal(r)
	if _, err := s.Call("unwritable-file", "files", args); err == nil {
		t.Fatal("Unwritable destination reported success")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	name := fmt.Sprintf("boostssh-minimal-%d", time.Now().UnixNano())
	pods := s.typed.CoreV1().Pods("boostssh-review")
	minimal, err := pods.Create(ctx, &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: core.PodSpec{
		RestartPolicy: core.RestartPolicyNever,
		Containers: []core.Container{{Name: "minimal", Image: "busybox:1.37.0", Env: []core.EnvVar{{Name: "PATH", Value: "/tools"}},
			Command:        []string{"/bin/sh", "-c", "/bin/mkdir /tools; /bin/ln -s /bin/busybox /tools/sh; exec /bin/sleep 300"},
			ReadinessProbe: &core.Probe{ProbeHandler: core.ProbeHandler{Exec: &core.ExecAction{Command: []string{"/tools/sh", "-c", ":"}}}, PeriodSeconds: 1}}},
	}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		zero := int64(0)
		pods.Delete(context.Background(), name, metav1.DeleteOptions{GracePeriodSeconds: &zero})
	})
	for len(minimal.Status.ContainerStatuses) == 0 || !minimal.Status.ContainerStatuses[0].Ready {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(100 * time.Millisecond)
		minimal, err = pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
	r = fileRequest{Namespace: "boostssh-review", Pod: name, UID: string(minimal.UID), Container: "minimal", Path: "/etc/hosts", Action: "read"}
	args, _ = json.Marshal(r)
	if _, err := s.Call("missing-file-utility", "files", args); err == nil || !strings.Contains(err.Error(), "container requires sha256sum") {
		t.Fatalf("Missing utility should be actionable: %v", err)
	}
}
