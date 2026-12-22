//go:build linux

package kubernetes

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func runNoReplace(t *testing.T, source, destination string) error {
	t.Helper()
	command := exec.Command("sh", "-c", renameNoReplaceScript, "boostssh", source, destination)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Logf("rename failed: %v: %s", err, output)
	}
	return err
}

func requireAtomicRename(t *testing.T, root string) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("renameat2 helper unavailable")
	}
	source, destination := filepath.Join(root, "probe-source"), filepath.Join(root, "probe-destination")
	if err := os.WriteFile(source, []byte("probe"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD,
		destination, unix.RENAME_NOREPLACE); err != nil {
		if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) {
			t.Skip("kernel or filesystem does not support renameat2")
		}
		t.Fatal(err)
	}
}

func TestRenameWithoutAtomicHelperLeavesBothPathsUntouched(t *testing.T) {
	root := t.TempDir()
	source, destination := filepath.Join(root, "source"), filepath.Join(root, "destination")
	if err := os.WriteFile(source, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("/bin/sh", "-c", renameNoReplaceScript, "boostssh", source, destination)
	command.Env = append(os.Environ(), "PATH=/no-such-bin")
	output, err := command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "Atomic rename requires") {
		t.Fatalf("expected atomic-helper error, got %v: %s", err, output)
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("source changed: %v", err)
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		t.Fatalf("destination was created: %v", err)
	}
}

func TestRenameNeverReplacesAnExistingFile(t *testing.T) {
	root := t.TempDir()
	requireAtomicRename(t, root)
	source, destination := filepath.Join(root, "source"), filepath.Join(root, "destination")
	if err := os.WriteFile(source, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(destination, []byte("other process"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := runNoReplace(t, source, destination); err == nil {
		t.Fatal("existing destination was accepted")
	}
	contents, err := os.ReadFile(destination)
	if err != nil || string(contents) != "other process" {
		t.Fatalf("destination changed: %s, %v", contents, err)
	}
	contents, err = os.ReadFile(source)
	if err != nil || string(contents) != "source" {
		t.Fatalf("source changed: %s, %v", contents, err)
	}
	newDestination := filepath.Join(root, "renamed")
	if err := runNoReplace(t, source, newDestination); err != nil {
		t.Fatal(err)
	}
	contents, err = os.ReadFile(newDestination)
	if err != nil || string(contents) != "source" {
		t.Fatalf("file rename failed: %s, %v", contents, err)
	}
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		t.Fatalf("source still exists: %v", err)
	}
	if err := os.WriteFile(source, []byte("source"), 0600); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(root, "existing-directory")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := runNoReplace(t, source, directory); err == nil {
		t.Fatal("existing directory accepted")
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("file moved inside destination directory: %v, %v", entries, err)
	}
}

func TestRenameMovesDirectoriesWithoutReplacingAnExistingPath(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "boostssh-rename-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	requireAtomicRename(t, root)
	source, destination := filepath.Join(root, "source"), filepath.Join(root, "destination")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "child"), []byte("safe"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := runNoReplace(t, source, destination); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(filepath.Join(destination, "child"))
	if err != nil || string(contents) != "safe" {
		t.Fatalf("directory was not moved: %s, %v", contents, err)
	}
	if _, err := os.Stat(source); !os.IsNotExist(err) {
		t.Fatalf("source still exists: %v", err)
	}
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := runNoReplace(t, source, destination); err == nil {
		t.Fatal("existing directory was replaced")
	}
	entries, err := os.ReadDir(destination)
	if err != nil || len(entries) != 1 || !strings.EqualFold(entries[0].Name(), "child") {
		t.Fatalf("existing directory changed: %v, %v", entries, err)
	}
}
