package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

// PrivateDir creates a directory protected from other users and groups.
func PrivateDir(t testing.TB) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	return path
}
