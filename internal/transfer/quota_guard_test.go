package transfer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

type quotaTestRunner struct {
	path     string
	disabled bool
}

func (r quotaTestRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	switch {
	case name == "/usr/bin/stat":
		return []byte("2049:256\n"), nil
	case len(args) >= 2 && args[0] == "inspect-internal":
		return []byte("256\n"), nil
	case len(args) >= 2 && args[0] == "subvolume":
		return []byte("Subvolume ID: 256\n"), nil
	case len(args) >= 2 && args[0] == "quota":
		enabled := "yes"
		if r.disabled {
			enabled = "no"
		}
		return []byte(fmt.Sprintf("Quotas on %s:\n  Enabled: %s\n  Mode: squota\n  Inconsistent: no\n  Override limits: no\n", r.path, enabled)), nil
	case len(args) >= 2 && args[0] == "qgroup":
		return []byte(fmt.Sprintf("qgroupid rfer excl max_rfer max_excl\n0/256 1024 1024 %d none %s\n", index.Tier2HardLimit, r.path)), nil
	default:
		return nil, fmt.Errorf("unexpected command %s %s", name, strings.Join(args, " "))
	}
}

func TestQuotaGuardCollectsProofWhileHeld(t *testing.T) {
	path := filepath.Join(t.TempDir(), "subvolume")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	basePermit := &descriptorTestPermit{pid: os.Getpid()}
	guard := &QuotaGuard{
		Base:          &chunkyTestGuard{permit: basePermit},
		SubvolumePath: path,
		Runner:        quotaTestRunner{path: path},
	}
	permit, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := permit.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if basePermit.closed || evidence.OSQuota.Path() != path || evidence.OSQuotaPath != path ||
		evidence.OSQuota.LimitBytes() != index.Tier2HardLimit || !evidence.EvictionGateHeld {
		t.Fatalf("quota evidence missing from held permit: %#v", evidence)
	}
	if err := permit.Close(); err != nil || !basePermit.closed {
		t.Fatalf("close: %v, closed %v", err, basePermit.closed)
	}
}

func TestQuotaGuardRejectsDisabledQuota(t *testing.T) {
	path := filepath.Join(t.TempDir(), "subvolume")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	guard := &QuotaGuard{
		Base:          &chunkyTestGuard{permit: &descriptorTestPermit{pid: os.Getpid()}},
		SubvolumePath: path,
		Runner:        quotaTestRunner{path: path, disabled: true},
	}
	permit, err := guard.Acquire(context.Background(), index.Key{Dimension: "overworld"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer permit.Close()
	if _, err := permit.Snapshot(context.Background()); err == nil {
		t.Fatal("accepted disabled quota")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := permit.Snapshot(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled snapshot: %v", err)
	}
}
