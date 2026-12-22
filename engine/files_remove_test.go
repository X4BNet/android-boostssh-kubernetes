package kubernetes

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestRemovalRespectsConfirmedType(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("requires a POSIX shell")
	}
	root := t.TempDir()
	file := filepath.Join(root, "file with spaces")
	dir := filepath.Join(root, "folder")
	if err := os.WriteFile(file, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	run := func(action, path string) error {
		cmd := exec.Command(sh, "-c", removalScript(action), "boostssh", filepath.ToSlash(path))
		return cmd.Run()
	}
	if run("rmdir", file) == nil || run("delete", dir) == nil {
		t.Fatal("allowed removal of the wrong type")
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "keep" {
		t.Fatal("file changed")
	}
	if err := run("rmdir", dir); err != nil {
		t.Fatal(err)
	}
	if err := run("delete", file); err != nil {
		t.Fatal(err)
	}
}
