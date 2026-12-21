package tierexport

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckLegacyTierState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		directory string
		file      string
		contents  string
		link      string
		valid     bool
	}{
		{name: "access marker", directory: "access", file: "r.-1.2.touch", contents: "123", valid: true},
		{name: "paper lease", directory: "paper-leases", file: "r.-1.2.lock", valid: true},
		{name: "nonempty lease", directory: "paper-leases", file: "r.-1.2.lock", contents: "data"},
		{name: "invalid lease name", directory: "paper-leases", file: "other.lock"},
		{name: "lease symlink", directory: "paper-leases", file: "r.-1.2.lock", link: "symlink"},
		{name: "lease hardlink", directory: "paper-leases", file: "r.-1.2.lock", link: "hardlink"},
		{name: "remote state", directory: "remote", file: "r.-1.2.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, ".world-tier", tc.directory)
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, tc.file)
			if tc.link != "" {
				target := filepath.Join(root, "target")
				if err := os.WriteFile(target, nil, 0600); err != nil {
					t.Fatal(err)
				}
				link := os.Link
				if tc.link == "symlink" {
					link = os.Symlink
				}
				if err := link(target, path); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			err := CheckLegacyTierState(context.Background(), root)
			if (err == nil) != tc.valid {
				t.Fatalf("valid = %t, error = %v", tc.valid, err)
			}
		})
	}
}
