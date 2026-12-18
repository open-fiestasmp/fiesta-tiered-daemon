package osquota

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type commandResult struct {
	name   string
	args   []string
	output string
	err    error
}

type sequenceRunner struct {
	t       *testing.T
	results []commandResult
	index   int
}

type symlinkSwapRunner struct {
	sequenceRunner
	path string
}

func (r *symlinkSwapRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	output, err := r.sequenceRunner.Run(ctx, name, args...)
	if name == btrfsCommand && len(args) > 0 && args[0] == "qgroup" {
		moved := r.path + ".moved"
		if renameErr := os.Rename(r.path, moved); renameErr != nil {
			r.t.Fatalf("move quota path: %v", renameErr)
		}
		if linkErr := os.Symlink(moved, r.path); linkErr != nil {
			r.t.Fatalf("replace quota path with symlink: %v", linkErr)
		}
	}
	return output, err
}

func (r *sequenceRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	r.t.Helper()
	if r.index >= len(r.results) {
		r.t.Fatalf("unexpected command %q %q", name, args)
	}
	want := r.results[r.index]
	r.index++
	if name != want.name || strings.Join(args, "\x00") != strings.Join(want.args, "\x00") {
		r.t.Fatalf("command = %q %q, want %q %q", name, args, want.name, want.args)
	}
	return []byte(want.output), want.err
}

func TestCollectBtrfsSimpleQuota(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "tier2")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	runner := collectorRunner(t, path, "256\n", "256\n", "256\n")
	proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, path, 80_000_000_000)
	if err != nil {
		t.Fatal(err)
	}
	if runner.index != len(runner.results) {
		t.Fatalf("ran %d commands, want %d", runner.index, len(runner.results))
	}
	if proof.Path() != path || proof.LimitBytes() != 80_000_000_000 || proof.UsedBytes() != 42_000_000_000 || proof.MeasuredAt().Before(started) || proof.MeasuredAt().After(time.Now().UTC()) {
		t.Fatalf("proof = %#v", proof)
	}
}

func TestCollectBtrfsSimpleQuotaFailsClosed(t *testing.T) {
	t.Run("quota disabled", func(t *testing.T) {
		path := makeSubvolumeDir(t)
		runner := collectorRunner(t, path, "256\n", "256\n", "256\n")
		runner.results[3].output = "Quotas on " + path + ":\n  Enabled: no\n  Mode: none\n  Inconsistent: no\n  Override limits: no\n"
		if proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, path, 80_000_000_000); err == nil || proof != (Proof{}) {
			t.Fatalf("proof=%#v err=%v, want disabled quota rejection", proof, err)
		}
	})

	t.Run("subvolume changed during measurement", func(t *testing.T) {
		path := makeSubvolumeDir(t)
		runner := collectorRunner(t, path, "256\n", "256\n", "257\n")
		if proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, path, 80_000_000_000); err == nil || proof != (Proof{}) {
			t.Fatalf("proof=%#v err=%v, want identity-change rejection", proof, err)
		}
	})

	t.Run("runner failure", func(t *testing.T) {
		path := makeSubvolumeDir(t)
		runner := collectorRunner(t, path, "256\n", "", "")
		runner.results[1].err = errors.New("command failed")
		if proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, path, 80_000_000_000); err == nil || proof != (Proof{}) {
			t.Fatalf("proof=%#v err=%v, want command failure", proof, err)
		}
	})

	t.Run("symlink path", func(t *testing.T) {
		target := makeSubvolumeDir(t)
		link := filepath.Join(t.TempDir(), "tier2")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		runner := &sequenceRunner{t: t}
		if proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, link, 80_000_000_000); err == nil || proof != (Proof{}) {
			t.Fatalf("proof=%#v err=%v, want symlink rejection", proof, err)
		}
		if runner.index != 0 {
			t.Fatalf("ran %d commands for a symlink path", runner.index)
		}
	})

	t.Run("path replaced with symlink during measurement", func(t *testing.T) {
		path := makeSubvolumeDir(t)
		base := collectorRunner(t, path, "256\n", "256\n", "256\n")
		runner := &symlinkSwapRunner{sequenceRunner: *base, path: path}
		if proof, err := CollectBtrfsSimpleQuota(context.Background(), runner, path, 80_000_000_000); err == nil || proof != (Proof{}) {
			t.Fatalf("proof=%#v err=%v, want path-swap rejection", proof, err)
		}
		if runner.index != 5 {
			t.Fatalf("ran %d commands after path swap, want no post-swap identity reads", runner.index)
		}
	})
}

func makeSubvolumeDir(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tier2")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func collectorRunner(t *testing.T, path, firstRootID, firstInode, secondRootID string) *sequenceRunner {
	t.Helper()
	show := "Subvolume ID: 256\n"
	status := "Quotas on " + path + ":\n  Enabled: yes\n  Mode: squota\n  Inconsistent: no\n  Override limits: no\n"
	qgroups := "qgroupid rfer excl max_rfer max_excl\n0/256 42000000000 42000000000 80000000000 none " + path + "\n"
	identity := func(rootID string) []commandResult {
		return []commandResult{
			{name: btrfsCommand, args: []string{"inspect-internal", "rootid", path}, output: rootID},
			{name: btrfsCommand, args: []string{"subvolume", "show", path}, output: show},
			{name: statCommand, args: []string{"-c", "%d:%i", "--", path}, output: "2049:" + firstInode},
		}
	}
	results := identity(firstRootID)
	results = append(results,
		commandResult{name: btrfsCommand, args: []string{"quota", "status", path}, output: status},
		commandResult{name: btrfsCommand, args: []string{"qgroup", "show", "--raw", "-r", "-e", path}, output: qgroups},
	)
	results = append(results, identity(secondRootID)...)
	return &sequenceRunner{t: t, results: results}
}
