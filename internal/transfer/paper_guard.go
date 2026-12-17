//go:build linux

package transfer

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/bundle"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/eviction"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
	"golang.org/x/sys/unix"
)

// These errors mean no Paper lease was acquired.
var (
	ErrPaperBusy        = errors.New("Paper tier lease is busy")
	ErrPaperUnavailable = errors.New("Paper tier control is not running")
)

// PaperGuard covers one dimension. Each root must be the actual mounted
// regionfs.Root for that component. It is never enabled by default.
type PaperGuard struct {
	ControlDirectory string
	Dimension        string
	VisibleRoot      string
	BackingRoot      string
	Roots            map[string]*regionfs.Root
}

func (g *PaperGuard) Acquire(ctx context.Context, key index.Key, paths []string) (Permit, error) {
	if g == nil || key.Dimension != g.Dimension ||
		(key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end") ||
		key.RegionX < -2147483648 || key.RegionX > 2147483647 ||
		key.RegionZ < -2147483648 || key.RegionZ > 2147483647 ||
		!cleanRoot(g.VisibleRoot) || !cleanRoot(g.BackingRoot) || g.VisibleRoot == g.BackingRoot ||
		len(g.Roots) != 3 || len(paths) == 0 {
		return nil, errors.New("invalid Paper guard configuration or region")
	}
	for _, component := range []string{"region", "entities", "poi"} {
		root := g.Roots[component]
		if root == nil {
			return nil, fmt.Errorf("missing %s FUSE root", component)
		}
		if err := root.VerifyMount(filepath.Join(g.VisibleRoot, component), filepath.Join(g.BackingRoot, component)); err != nil {
			return nil, fmt.Errorf("verify %s mount: %w", component, err)
		}
	}
	seen := make(map[string]bool)
	for _, path := range paths {
		component := filepath.Base(filepath.Dir(path))
		if !cleanRoot(path) || seen[path] || (component != "region" && component != "entities" && component != "poi") ||
			filepath.Dir(path) != filepath.Join(g.BackingRoot, component) {
			return nil, errors.New("region path does not match the verified backing roots")
		}
		member, err := bundle.IsRegionMember(filepath.Base(path), key)
		if err != nil || !member {
			return nil, errors.New("invalid region member")
		}
		seen[path] = true
	}
	gate, err := lockPaperStartup(ctx, g.ControlDirectory)
	if err != nil {
		return nil, err
	}
	p := &paperPermit{gate: gate, roots: g.Roots, paths: append([]string(nil), paths...)}
	fail := func(err error) (Permit, error) { return nil, errors.Join(err, p.Close()) }
	socket := filepath.Join(g.ControlDirectory, "control.sock")
	if err := privateSocket(socket); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if closeErr := p.Close(); closeErr != nil {
				return nil, closeErr
			}
			return nil, ErrPaperUnavailable
		}
		return fail(err)
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return fail(fmt.Errorf("connect to Paper control: %w", err))
	}
	p.conn = conn.(*net.UnixConn)
	p.reader = bufio.NewReaderSize(p.conn, 1024)
	pid, err := peerPID(p.conn)
	if err != nil {
		return fail(err)
	}
	p.pid = pid
	line, err := p.exchange(ctx, fmt.Sprintf("ACQUIRE %s %d %d", key.Dimension, key.RegionX, key.RegionZ))
	if err != nil {
		return fail(fmt.Errorf("acquire Paper lease: %w", err))
	}
	if line == "ERR unavailable" {
		if err := p.Close(); err != nil {
			return nil, fmt.Errorf("close refused Paper lease: %w", err)
		}
		return nil, ErrPaperBusy
	}
	parts := strings.Fields(line)
	if len(parts) != 3 || parts[0] != "OK" || parts[1] != strconv.Itoa(pid) {
		return fail(errors.New("Paper rejected lease or peer identity did not match"))
	}
	root, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || string(root) != g.VisibleRoot {
		return fail(errors.New("Paper dimension root did not match the verified mount"))
	}
	p.held = true
	p.at = time.Now()
	for _, component := range []string{"region", "entities", "poi"} {
		root := g.Roots[component]
		unlock, err := root.LockEvictionContext(ctx)
		if err != nil {
			return fail(fmt.Errorf("lock %s FUSE root: %w", component, err))
		}
		p.unlocks = append(p.unlocks, unlock)
		if err := root.VerifyMount(filepath.Join(g.VisibleRoot, component), filepath.Join(g.BackingRoot, component)); err != nil {
			return fail(fmt.Errorf("recheck %s mount: %w", component, err))
		}
	}
	p.fuseAt = time.Now()
	if _, err := p.Snapshot(ctx); err != nil {
		return fail(err)
	}
	return p, nil
}

func cleanRoot(path string) bool {
	return filepath.IsAbs(path) && path != "/" && filepath.Clean(path) == path
}

func lockPaperStartup(ctx context.Context, dir string) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if !cleanRoot(dir) || err != nil || resolved != dir {
		return nil, errors.New("control directory must be a real absolute path")
	}
	var ds unix.Stat_t
	if err := unix.Lstat(dir, &ds); err != nil || ds.Mode&unix.S_IFMT != unix.S_IFDIR ||
		ds.Mode&0777 != 0700 || ds.Uid != uint32(os.Geteuid()) {
		return nil, errors.New("control directory must be private and owned by the current user")
	}
	path := filepath.Join(dir, "control.lock")
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open Paper startup gate: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	var st, named unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0777 != 0600 || st.Uid != ds.Uid || st.Nlink != 1 ||
		unix.Lstat(path, &named) != nil || st.Dev != named.Dev || st.Ino != named.Ino {
		file.Close()
		return nil, errors.New("unsafe Paper startup gate")
	}
	lock := unix.Flock_t{Type: unix.F_WRLCK, Whence: int16(unix.SEEK_SET)}
	if err := unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &lock); err != nil {
		file.Close()
		return nil, fmt.Errorf("lock Paper startup gate: %w", err)
	}
	return file, nil
}

func privateSocket(path string) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return fmt.Errorf("inspect Paper socket: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFSOCK || st.Mode&0777 != 0600 ||
		st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return errors.New("Paper socket must be private and owned by the current user")
	}
	return nil
}

func peerPID(conn *net.UnixConn) (int, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *unix.Ucred
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		cred, sockErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return 0, err
	}
	if sockErr != nil || cred == nil || cred.Pid <= 0 || cred.Uid != uint32(os.Geteuid()) {
		return 0, errors.New("Paper peer credentials do not match the current user")
	}
	return int(cred.Pid), nil
}

type paperPermit struct {
	mu      sync.Mutex
	gate    *os.File
	conn    *net.UnixConn
	reader  *bufio.Reader
	pid     int
	at      time.Time
	fuseAt  time.Time
	unlocks []func()
	roots   map[string]*regionfs.Root
	paths   []string
	held    bool
	closed  bool
}

func (p *paperPermit) PaperPID() int { return p.pid }

func (p *paperPermit) exchange(ctx context.Context, command string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	deadline := time.Now().Add(12 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := p.conn.SetDeadline(deadline); err != nil {
		return "", err
	}
	if _, err := fmt.Fprintln(p.conn, command); err != nil {
		return "", err
	}
	line, err := p.reader.ReadSlice('\n')
	if err != nil {
		return "", err
	}
	if len(line) > 512 {
		return "", errors.New("Paper response is too long")
	}
	return strings.TrimSuffix(string(line), "\n"), nil
}

func (p *paperPermit) Snapshot(ctx context.Context) (eviction.Evidence, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || !p.held || p.fuseAt.IsZero() {
		return eviction.Evidence{}, errors.New("Paper permit is not held")
	}
	line, err := p.exchange(ctx, "PING")
	if err != nil || line != "HELD" {
		return eviction.Evidence{}, errors.Join(errors.New("Paper no longer confirms the lease"), err)
	}
	line, err = p.exchange(ctx, "ACCESS")
	if err != nil {
		return eviction.Evidence{}, fmt.Errorf("read Paper access history: %w", err)
	}
	access, started, err := parsePaperAccess(line)
	if err != nil {
		return eviction.Evidence{}, err
	}
	accessAt := time.Now()
	var open []string
	for component, root := range p.roots {
		var names []string
		for _, path := range p.paths {
			if filepath.Base(filepath.Dir(path)) == component {
				names = append(names, filepath.Base(path))
			}
		}
		files, err := root.OpenFiles(names)
		if err != nil {
			return eviction.Evidence{}, fmt.Errorf("inspect %s FUSE handles: %w", component, err)
		}
		open = append(open, files...)
	}
	now := time.Now()
	return eviction.Evidence{
		AccessSnapshotAt: accessAt, AccessVerified: true,
		TrackingStartedAt: started, RegionAccessAt: access,
		ProximityBarrierAt: p.at, ProximityBarrierHeld: true,
		PlayerSnapshotAt: now, PlayerSnapshotVerified: true,
		EvictionGateAt: p.fuseAt, EvictionGateHeld: true, OpenFDPaths: open,
	}, nil
}

func parsePaperAccess(line string) (time.Time, time.Time, error) {
	parts := strings.Fields(line)
	if len(parts) != 3 || parts[0] != "ACCESS" {
		return time.Time{}, time.Time{}, errors.New("Paper did not verify access tracking")
	}
	access, errAccess := strconv.ParseInt(parts[1], 10, 64)
	started, errStarted := strconv.ParseInt(parts[2], 10, 64)
	if errAccess != nil || errStarted != nil || access < 0 || started <= 0 ||
		access > 253402300799999 || started > 253402300799999 {
		return time.Time{}, time.Time{}, errors.New("Paper returned invalid access history")
	}
	var last time.Time
	if access != 0 {
		last = time.UnixMilli(access)
	}
	return last, time.UnixMilli(started), nil
}

func (p *paperPermit) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	for i := len(p.unlocks) - 1; i >= 0; i-- {
		p.unlocks[i]()
	}
	var err error
	if p.conn != nil {
		if p.held {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			line, releaseErr := p.exchange(ctx, "RELEASE")
			cancel()
			if releaseErr != nil || line != "RELEASED" {
				err = errors.Join(errors.New("Paper did not acknowledge lease release"), releaseErr)
			}
		}
		err = errors.Join(err, p.conn.Close())
	}
	if p.gate != nil {
		err = errors.Join(err, p.gate.Close())
	}
	return err
}
