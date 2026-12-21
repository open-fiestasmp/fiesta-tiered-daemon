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
	"sync"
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
	if g == nil || g.Owner == nil || g.Chunky == nil {
		return nil, errors.New("invalid offline recovery configuration")
	}
	if err := g.verifyRoot(root, key.Dimension); err != nil {
		return nil, err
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

func (g *OfflinePaperGuard) verifyRoot(root, dimension string) error {
	if g == nil || g.Roots[dimension] != root || !cleanRoot(root) ||
		(dimension != "overworld" && dimension != "nether" && dimension != "end") {
		return errors.New("invalid offline dimension root")
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		return errors.New("offline backing root must be a real directory")
	}
	for _, path := range []string{root, filepath.Join(root, "region"), filepath.Join(root, "entities"), filepath.Join(root, "poi")} {
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); errors.Is(err, unix.ENOENT) && path != root && filepath.Base(path) != "region" {
			continue
		} else if err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
			return fmt.Errorf("invalid offline directory %s", path)
		}
		var fs unix.Statfs_t
		if err := unix.Statfs(path, &fs); err != nil || fs.Type == unix.FUSE_SUPER_MAGIC {
			return errors.New("offline recovery cannot access a FUSE mount")
		}
	}
	return nil
}

// OfflineSession holds the Paper startup and Chunky barriers across recovery
// and mounting. Nested permits keep the session alive until each operation ends.
type OfflineSession struct {
	lifetime sync.RWMutex
	guard    *OfflinePaperGuard
	permit   io.Closer
	roots    map[string][2]uint64
	closed   bool
}

func (g *OfflinePaperGuard) Begin(ctx context.Context) (*OfflineSession, error) {
	return g.begin(ctx, requireStoppedService)
}

func (g *OfflinePaperGuard) begin(ctx context.Context, stopped func(context.Context, string) error) (*OfflineSession, error) {
	if g == nil || len(g.Roots) != 3 {
		return nil, errors.New("all three offline roots are required")
	}
	copyGuard := *g
	copyGuard.Roots = make(map[string]string, 3)
	identities := make(map[string][2]uint64, 3)
	for _, dimension := range []string{"overworld", "nether", "end"} {
		copyGuard.Roots[dimension] = g.Roots[dimension]
		if err := copyGuard.verifyRoot(g.Roots[dimension], dimension); err != nil {
			return nil, err
		}
		id, err := offlineRootIdentity(g.Roots[dimension])
		if err != nil {
			return nil, err
		}
		identities[dimension] = id
	}
	permit, err := copyGuard.acquireOffline(ctx, copyGuard.Roots["overworld"], index.Key{Dimension: "overworld"}, stopped)
	if err != nil {
		return nil, err
	}
	for _, dimension := range []string{"overworld", "nether", "end"} {
		id, err := offlineRootIdentity(copyGuard.Roots[dimension])
		if err != nil || id != identities[dimension] {
			return nil, errors.Join(errors.New("offline dimension root changed while acquiring barriers"), err, permit.Close())
		}
	}
	return &OfflineSession{guard: &copyGuard, permit: permit, roots: identities}, nil
}

func offlineRootIdentity(path string) ([2]uint64, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return [2]uint64{}, errors.New("offline root identity is unavailable")
	}
	return [2]uint64{uint64(st.Dev), st.Ino}, nil
}

func (s *OfflineSession) AcquireOffline(ctx context.Context, root string, key index.Key) (io.Closer, error) {
	if s == nil || !s.lifetime.TryRLock() {
		return nil, errors.New("offline session is closing")
	}
	fail := func(err error) (io.Closer, error) { s.lifetime.RUnlock(); return nil, err }
	if s.closed || s.guard == nil {
		return fail(errors.New("offline session is closed"))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if err := s.guard.Owner.Verify(); err != nil {
		return fail(err)
	}
	if err := s.guard.verifyRoot(root, key.Dimension); err != nil {
		return fail(err)
	}
	id, err := offlineRootIdentity(root)
	if err != nil || id != s.roots[key.Dimension] {
		return fail(errors.New("offline dimension root was replaced"))
	}
	return &sessionLease{session: s}, nil
}

type sessionLease struct {
	session *OfflineSession
	once    sync.Once
}

func (l *sessionLease) Close() error {
	l.once.Do(l.session.lifetime.RUnlock)
	return nil
}

func (s *OfflineSession) Close() error {
	if s == nil {
		return nil
	}
	s.lifetime.Lock()
	defer s.lifetime.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.permit.Close()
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
