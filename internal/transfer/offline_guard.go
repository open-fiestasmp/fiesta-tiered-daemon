//go:build linux

package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/startup"
	"golang.org/x/sys/unix"
)

// OfflineGuard holds the startup and writer barriers throughout recovery.
type OfflineGuard interface {
	AcquireOffline(context.Context, string, index.Key) (io.Closer, error)
}

// OfflinePaperGuard is for a stopped, exclusively managed Paper service whose
// patched startup always acquires the configured control lock before opening
// worlds. Roots must be the backing directories, before any FUSE mounts.
type OfflinePaperGuard struct {
	Owner            *startup.Owner
	ControlDirectory string
	Roots            map[string]string
	Chunky           *chunkylock.Lock
	Service          string
}

func (g *OfflinePaperGuard) AcquireOffline(ctx context.Context, root string, key index.Key) (io.Closer, error) {
	return g.acquireOffline(ctx, root, key, requireStoppedService)
}

func (g *OfflinePaperGuard) acquireOffline(ctx context.Context, root string, key index.Key, stopped func(context.Context, string) error) (io.Closer, error) {
	if g == nil || g.Owner == nil || g.Chunky == nil || g.Roots[key.Dimension] != root || !cleanRoot(root) ||
		(key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end") {
		return nil, errors.New("invalid offline recovery configuration")
	}
	owner, err := g.Owner.Hold()
	if err != nil {
		return nil, err
	}
	retained := false
	defer func() {
		if !retained {
			_ = owner.Close()
		}
	}()
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return nil, errors.New("offline backing root must be a real directory")
	}
	for _, path := range []string{root, filepath.Join(root, "region"), filepath.Join(root, "entities"), filepath.Join(root, "poi")} {
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); errors.Is(err, unix.ENOENT) && path != root && filepath.Base(path) != "region" {
			continue
		} else if err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
			return nil, fmt.Errorf("invalid offline directory %s", path)
		}
		var fs unix.Statfs_t
		if err := unix.Statfs(path, &fs); err != nil || fs.Type == unix.FUSE_SUPER_MAGIC {
			return nil, errors.New("offline recovery cannot access a FUSE mount")
		}
	}
	gate, err := lockPaperStartup(ctx, g.ControlDirectory)
	if err != nil {
		return nil, err
	}
	lease, err := g.Chunky.TryAcquire()
	if err != nil {
		return nil, errors.Join(err, gate.Close())
	}
	permit := &offlinePermit{gate: gate, chunky: lease, owner: owner}
	retained = true
	fail := func(err error) (io.Closer, error) { return nil, errors.Join(err, permit.Close()) }
	if _, err := os.Lstat(filepath.Join(g.ControlDirectory, "control.sock")); !errors.Is(err, os.ErrNotExist) {
		return fail(errors.New("Paper control socket exists or cannot be inspected"))
	}
	if err := stopped(ctx, g.Service); err != nil {
		return fail(err)
	}
	return permit, nil
}

var serviceName = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.@:-]*\.service$`)

func requireStoppedService(ctx context.Context, name string) error {
	if !serviceName.MatchString(name) {
		return errors.New("a specific Paper systemd service is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/systemctl", "show", "--property=LoadState,ActiveState,SubState,MainPID,ControlPID", "--", name)
	output, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("inspect Paper service: %w", err)
	}
	return stoppedServiceStatus(string(output))
}

func stoppedServiceStatus(output string) error {
	values := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		key, value, ok := strings.Cut(line, "=")
		_, duplicate := values[key]
		if !ok || duplicate {
			return errors.New("invalid Paper service status")
		}
		values[key] = value
	}
	if len(values) != 5 || values["LoadState"] != "loaded" || values["ActiveState"] != "inactive" || values["SubState"] != "dead" ||
		values["MainPID"] != "0" || values["ControlPID"] != "0" {
		return errors.New("Paper service is not confirmed stopped")
	}
	return nil
}

type offlinePermit struct {
	gate   *os.File
	chunky *chunkylock.Lease
	owner  io.Closer
}

func (p *offlinePermit) Close() error {
	return errors.Join(p.chunky.Close(), p.gate.Close(), p.owner.Close())
}
