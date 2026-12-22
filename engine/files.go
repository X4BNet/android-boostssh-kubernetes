package kubernetes

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/tools/remotecommand"
)

// File paths are passed as positional arguments, never interpolated into shell
// source. Transfers use raw byte streams, so there is no tar extraction surface.
type fileRequest struct{ Namespace, Pod, Container, UID, Action, Path, Destination, Data string }

func (s *Session) fileExec(ctx context.Context, r fileRequest, script string, input io.Reader, output io.Writer) error {
	sr := streamRequest{Namespace: r.Namespace, Pod: r.Pod, Container: r.Container, UID: r.UID, Command: []string{"sh", "-c", script, "boostssh", r.Path, r.Destination}}
	if e := s.checkPod(ctx, sr); e != nil {
		return fmt.Errorf("File %s: verify pod: %w", r.Action, e)
	}
	// Kubernetes waits for every requested channel before starting SPDY exec.
	// Request stdin only when StreamOptions will actually open that channel.
	exec, e := s.executorContext(sr, input != nil, ctx, nil)
	if e != nil {
		return fmt.Errorf("File %s: prepare exec: %w", r.Action, e)
	}
	var stderr limitedBuffer
	e = exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: input, Stdout: output, Stderr: &stderr})
	if out, ok := output.(*limitedBuffer); ok && out.Exceeded() {
		return errors.New("Output exceeds 8 MiB; use a download")
	}
	if e != nil && stderr.Len() > 0 {
		return errors.New(strings.TrimSpace(stderr.String()))
	}
	if e != nil {
		return fmt.Errorf("File %s: exec stream: %w", r.Action, e)
	}
	return e
}

// client-go can finish cancellation before its copying goroutines exit. Do not
// embed bytes.Buffer: its promoted ReadFrom also bypasses the Write size limit.
type limitedBuffer struct {
	mu       sync.Mutex
	buffer   bytes.Buffer
	exceeded bool
}

func (b *limitedBuffer) Len() int       { b.mu.Lock(); defer b.mu.Unlock(); return b.buffer.Len() }
func (b *limitedBuffer) String() string { b.mu.Lock(); defer b.mu.Unlock(); return b.buffer.String() }
func (b *limitedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buffer.Bytes())
}
func (b *limitedBuffer) Exceeded() bool { b.mu.Lock(); defer b.mu.Unlock(); return b.exceeded }

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	remaining := 8*1024*1024 - b.buffer.Len()
	if remaining <= 0 {
		b.exceeded = true
		return 0, errors.New("Output exceeds 8 MiB; use a download")
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	b.buffer.Write(p)
	if len(p) < n {
		b.exceeded = true
		return len(p), errors.New("Output exceeds 8 MiB; use a download")
	}
	return n, nil
}

func (s *Session) files(ctx context.Context, arguments []byte) (interface{}, error) {
	var r fileRequest
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	if !strings.HasPrefix(r.Path, "/") || strings.ContainsRune(r.Path, 0) {
		return nil, errors.New("An absolute container path is required")
	}
	var out limitedBuffer
	var script string
	var input io.Reader
	var expected string
	switch r.Action {
	case "list":
		script = `test -d "$1" || exit 1; for f in "$1"/.[!.]* "$1"/..?* "$1"/*; do test -e "$f" || test -L "$f" || continue; if test -d "$f"; then printf 'd\000'; else printf 'f\000'; fi; printf '%s\000' "$f"; done`
	case "read":
		var err error
		expected, err = s.fileDigest(ctx, r)
		if err != nil {
			return nil, err
		}
		script = requireFileTool("cat wc") + `test "$(wc -c < "$1")" -le 8388608 || { printf 'Output exceeds 8 MiB; use a download\n' >&2; exit 1; }; cat -- "$1"`
	case "write":
		data, e := base64.StdEncoding.DecodeString(r.Data)
		if e != nil {
			return nil, e
		}
		input = bytes.NewReader(data)
		digest := sha256.Sum256(data)
		script = atomicFileWrite(hex.EncodeToString(digest[:]))
	case "rename":
		if !strings.HasPrefix(r.Destination, "/") || strings.ContainsRune(r.Destination, 0) {
			return nil, errors.New("An absolute destination is required")
		}
		script = renameNoReplaceScript
	case "delete", "rmdir":
		script = removalScript(r.Action)
	case "mkdir":
		script = requireFileTool("mkdir") + `mkdir -- "$1"`
	default:
		return nil, errors.New("Unsupported file action")
	}
	execute := s.fileExec
	if input != nil {
		execute = s.fileWriteExec
	}
	if e := execute(ctx, r, script, input, &out); e != nil {
		return nil, e
	}
	if r.Action == "read" {
		actual := sha256.Sum256(out.Bytes())
		if hex.EncodeToString(actual[:]) != expected {
			return nil, errors.New("File integrity check failed; reload before editing")
		}
	}
	if r.Action == "list" {
		parts := bytes.Split(out.Bytes(), []byte{0})
		entries := []map[string]string{}
		for i := 0; i+1 < len(parts); i += 2 {
			entries = append(entries, map[string]string{"type": string(parts[i]), "path": string(parts[i+1])})
		}
		return entries, nil
	}
	return map[string]string{"data": base64.StdEncoding.EncodeToString(out.Bytes()), "result": "Complete"}, nil
}

// Keep the confirmed target type even if the path changes after listing.
func removalScript(action string) string {
	switch action {
	case "rmdir":
		return requireFileTool("rmdir") + `rmdir -- "$1"`
	case "delete":
		return requireFileTool("rm") + `rm -- "$1"`
	default:
		return "exit 1"
	}
}

func requireFileTool(names string) string {
	return `for tool in ` + names + `; do command -v "$tool" >/dev/null 2>&1 || { printf 'File operation unavailable: container requires %s\n' "$tool" >&2; exit 127; }; done; `
}

// renameat2 makes the no-overwrite guarantee atomic, including for directories.
// Fail closed when the syscall helper is unavailable: link then unlink can
// leave both names behind if unlink fails after the link succeeds.
var renameNoReplaceScript = `if command -v python3 >/dev/null 2>&1; then
  if python3 -c 'import ctypes, errno, os, sys
libc = ctypes.CDLL(None, use_errno=True)
rename = getattr(libc, "renameat2", None)
if rename is None: sys.exit(78)
rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
if rename(-100, os.fsencode(sys.argv[1]), -100, os.fsencode(sys.argv[2]), 1) != 0:
    code = ctypes.get_errno()
    if code in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP): sys.exit(78)
    print("Rename failed: " + os.strerror(code), file=sys.stderr)
    sys.exit(1)' "$1" "$2"; then
    exit 0
  else
    result=$?
    test "$result" -eq 78 || exit "$result"
  fi
fi
printf 'Atomic rename requires python3 and renameat2 in this container\n' >&2
exit 1`

// Buffer edits into a sibling temporary file, then replace in one rename.
var fileWriteTarget = `if test -L "$1"; then printf 'Cannot replace a symbolic link; open its target path to edit it\n' >&2; exit 1; fi; if test -e "$1" && ! test -f "$1"; then printf 'Destination is not a regular file\n' >&2; exit 1; fi; `

// Preserve an existing file's owner and mode rather than replacing a readable config
// or executable with mktemp's 0600 defaults. Do not follow or silently remove symlinks.
var preserveFileAttributes = `if test -e "$1"; then ` + requireFileTool("stat chown chmod") + `owner=$(stat -c '%u:%g' -- "$1") && mode=$(stat -c '%a' -- "$1") && chown "$owner" -- "$tmp" && chmod "$mode" -- "$tmp" || exit; fi; `

func verifyFileDigest(digest string) string {
	// digest is computed locally, never supplied as shell source by a caller.
	return requireFileTool("sha256sum") + `actual=$(sha256sum < "$tmp") || exit; test "${actual%% *}" = '` + digest + `' || { printf 'Transfer integrity check failed; destination unchanged\n' >&2; exit 1; }; `
}

func atomicFileWrite(digest string) string {
	return requireFileTool("dd mktemp mv rm sha256sum") + fileWriteTarget + `tmp=$(mktemp "${1}.boostssh-XXXXXX") || exit; trap 'rm -f -- "$tmp"' EXIT HUP INT TERM; ` + receiveFileData(`"$tmp"`) + verifyFileDigest(digest) + fileWriteTarget + preserveFileAttributes + `mv -f -- "$tmp" "$1"`
}

// Finish the application protocol before closing exec stdin. Some CRI runtimes
// tear down the remote reader as soon as the transport half-closes, losing data
// already accepted by the client. Bounded length-prefixed frames and an explicit end
// marker let the remote process acknowledge completion through its exit status.
// No command is retried and an interrupted stream never commits a partial file.
func receiveFileData(target string) string {
	return `dd if=/dev/null of=/dev/null iflag=fullblock 2>/dev/null || { printf 'File operation unavailable: container dd requires iflag=fullblock\n' >&2; exit 127; }; receive_file() { while IFS= read -r size; do case "$size" in ''|*[!0-9]*) return 1;; esac; test "$size" -le 32768 || return 1; if test "$size" = 0; then return 0; fi; dd bs="$size" count=1 iflag=fullblock 2>/dev/null || return; done; printf 'Upload interrupted before end marker\n' >&2; return 1; }; receive_file > ` + target + ` || exit; `
}

type framedFileInput struct {
	ctx      context.Context
	input    io.Reader
	pending  []byte
	complete bool
}

func (f *framedFileInput) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(f.pending) == 0 {
		if f.complete {
			<-f.ctx.Done()
			return 0, f.ctx.Err()
		}
		data := make([]byte, 32*1024)
		n, err := f.input.Read(data)
		if err != nil && err != io.EOF {
			return 0, err
		}
		if n > 0 {
			f.pending = append([]byte(strconv.Itoa(n)+"\n"), data[:n]...)
		}
		if err == io.EOF {
			f.pending = append(f.pending, '0', '\n')
			f.complete = true
		}
	}
	n := copy(p, f.pending)
	f.pending = f.pending[n:]
	return n, nil
}

func (s *Session) fileWriteExec(ctx context.Context, r fileRequest, script string, input io.Reader, output io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	return s.fileExec(ctx, r, script, &framedFileInput{ctx: ctx, input: input}, output)
}

// An exec server can end a stream with success before all bytes arrive. Check
// content independently before committing an upload or reporting a download complete.
type transferDigest struct {
	mu  sync.Mutex
	h   hash.Hash
	eof bool
}

func newTransferDigest() *transferDigest { return &transferDigest{h: sha256.New()} }
func (d *transferDigest) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.h.Write(p)
}
func (d *transferDigest) value() (string, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return hex.EncodeToString(d.h.Sum(nil)), d.eof
}

type verifiedInput struct {
	io.Reader
	digest *transferDigest
}

func (v verifiedInput) Read(p []byte) (int, error) {
	n, err := v.Reader.Read(p)
	v.digest.mu.Lock()
	defer v.digest.mu.Unlock()
	v.digest.h.Write(p[:n])
	if err == io.EOF {
		v.digest.eof = true
	}
	return n, err
}

func (s *Session) fileDigest(ctx context.Context, r fileRequest) (string, error) {
	var checksum limitedBuffer
	err := s.fileExec(ctx, r, requireFileTool("sha256sum")+`sha256sum < "$1"`, nil, &checksum)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(checksum.String())
	if len(fields) == 0 {
		return "", errors.New("Could not verify file integrity")
	}
	decoded, err := hex.DecodeString(fields[0])
	if err != nil || len(decoded) != sha256.Size {
		return "", errors.New("Could not verify file integrity")
	}
	return fields[0], nil
}

// Download and Upload stream individual files without buffering their contents.
// Android owns document-provider streams and observes bytes transferred.
func (s *Session) Download(arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	var r fileRequest
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	if !strings.HasPrefix(r.Path, "/") || strings.ContainsRune(r.Path, 0) {
		return nil, errors.New("Absolute file path required")
	}
	ctx, cancel := context.WithCancel(s.ctx)
	reader, writer := io.Pipe()
	st := &Stream{read: reader, write: writer, resize: make(chan remotecommand.TerminalSize, 1), cancel: cancel}
	go func() {
		defer cancel()
		expected, e := s.fileDigest(ctx, r)
		digest := newTransferDigest()
		if e == nil {
			e = s.fileExec(ctx, r, requireFileTool("cat")+`cat -- "$1"`, nil, io.MultiWriter(writer, digest))
		}
		if actual, _ := digest.value(); e == nil && actual != expected {
			e = errors.New("Download integrity check failed; destination may be partial or the source changed")
		}
		writer.CloseWithError(e)
	}()
	return st, nil
}
func (s *Session) Upload(arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	var r fileRequest
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	if !strings.HasPrefix(r.Path, "/") || strings.ContainsRune(r.Path, 0) {
		return nil, errors.New("Absolute file path required")
	}
	var random [16]byte
	if _, e := rand.Read(random[:]); e != nil {
		return nil, e
	}
	r.Destination = r.Path + ".boostssh-" + hex.EncodeToString(random[:])
	ctx, cancel := context.WithCancel(s.ctx)
	reader, writer := io.Pipe()
	inputReader, inputWriter := io.Pipe()
	st := &Stream{read: reader, write: writer, input: inputWriter, resize: make(chan remotecommand.TerminalSize, 1), cancel: cancel}
	go func() {
		defer cancel()
		defer inputReader.Close()
		// Explicit SendEOF is the commit signal. Closing/cancelling a stream must
		// never rename a partial upload over the destination.
		digest := newTransferDigest()
		e := s.fileWriteExec(ctx, r, requireFileTool("dd mv rm sha256sum")+fileWriteTarget+`umask 077; set -C; `+receiveFileData(`"$2"`), verifiedInput{inputReader, digest}, writer)
		inputReader.Close()
		expected, consumed := digest.value()
		if e == nil && ctx.Err() == nil && st.inputComplete.Load() && consumed {
			e = s.fileExec(ctx, r, fileWriteTarget+`tmp="$2"; `+verifyFileDigest(expected)+preserveFileAttributes+`mv -f -- "$2" "$1"`, nil, writer)
		} else if e == nil {
			e = errors.New("Upload interrupted before commit")
		}
		cleanup, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		s.fileExec(cleanup, r, `rm -f -- "$2"`, nil, io.Discard)
		cancelCleanup()
		writer.CloseWithError(e)
	}()
	return st, nil
}
