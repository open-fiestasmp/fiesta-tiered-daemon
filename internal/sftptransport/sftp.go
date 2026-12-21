package sftptransport

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/sys/unix"
)

type Config struct {
	Address           string
	Username          string
	IdentityFile      string
	HostKeySHA256     string
	HostKeyAlgorithm  string
	QuotaVolumeImage  string
	QuotaDriverSHA256 string
	Root              string
	ConnectTimeout    time.Duration
}

// Authority identifies the authenticated account on the pinned host.
func (c Config) Authority() string { return c.HostKeySHA256 + "/" + c.Username }

type Session struct {
	SSH       *ssh.Client
	SFTP      *sftp.Client
	Root      string
	closed    chan struct{}
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error
}

func (s *Session) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.closed != nil {
			close(s.closed)
		}
		if s.cancel != nil {
			s.cancel()
		}
		// Closing the transport first releases pending SFTP requests even if
		// the remote subsystem has stopped responding.
		if s.SSH != nil {
			s.closeErr = s.SSH.Close()
		}
		if s.SFTP != nil {
			if err := s.SFTP.Close(); s.closeErr == nil && s.SSH == nil {
				s.closeErr = err
			}
		}
	})
	return s.closeErr
}

func (c Config) Validate() error {
	host, port, err := net.SplitHostPort(c.Address)
	if err != nil || host == "" {
		return errors.New("SFTP address must be host:port")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("SFTP port must be between 1 and 65535")
	}
	if strings.TrimSpace(c.Username) == "" || !path.IsAbs(c.IdentityFile) {
		return errors.New("SFTP username and absolute identity-file path are required")
	}
	if !validFingerprint(c.HostKeySHA256) {
		return errors.New("a pinned SHA-256 host-key fingerprint is required")
	}
	if _, err := hostKeyAlgorithms(c.HostKeyAlgorithm); err != nil {
		return err
	}
	if !path.IsAbs(c.Root) || path.Clean(c.Root) != c.Root || c.Root == "/" || strings.Contains(c.Root, "//") {
		return errors.New("SFTP root must be a clean absolute path below the filesystem root")
	}
	for _, component := range strings.Split(strings.TrimPrefix(c.Root, "/"), "/") {
		if component == "" || component == "." || component == ".." {
			return errors.New("SFTP root contains an unsafe path component")
		}
	}
	if c.QuotaVolumeImage != "" || c.QuotaDriverSHA256 != "" {
		hash, err := hex.DecodeString(c.QuotaDriverSHA256)
		if !path.IsAbs(c.QuotaVolumeImage) || path.Clean(c.QuotaVolumeImage) != c.QuotaVolumeImage ||
			path.Base(c.QuotaVolumeImage) != "volume.ext4" || err != nil || len(hash) != 32 {
			return errors.New("a clean volume image path and driver SHA-256 are required")
		}
	}
	if c.ConnectTimeout <= 0 {
		return errors.New("SFTP connect timeout must be positive")
	}
	return nil
}

func Dial(ctx context.Context, config Config) (*Session, error) {
	sshClient, err := DialSSH(ctx, config)
	if err != nil {
		return nil, err
	}
	return OpenSFTP(ctx, sshClient, config.Root)
}

// OpenSFTP takes ownership of an authenticated SSH client, including on error.
func OpenSFTP(ctx context.Context, sshClient *ssh.Client, root string) (*Session, error) {
	if sshClient == nil {
		return nil, errors.New("authenticated SSH client is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	opened := false
	defer func() {
		if !opened {
			cancel()
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = sshClient.Close() })
	sftpClient, err := sftp.NewClient(sshClient, sftp.MaxPacket(32<<10),
		sftp.MaxConcurrentRequestsPerFile(32), sftp.UseConcurrentWrites(true))
	stop()
	if err != nil {
		_ = sshClient.Close()
		return nil, fmt.Errorf("start Tier 2 SFTP: %w", err)
	}
	if _, ok := sftpClient.HasExtension("fsync@openssh.com"); !ok {
		_ = sshClient.Close()
		_ = sftpClient.Close()
		return nil, errors.New("Tier 2 SFTP server lacks fsync@openssh.com")
	}
	if _, ok := sftpClient.HasExtension("posix-rename@openssh.com"); !ok {
		_ = sshClient.Close()
		_ = sftpClient.Close()
		return nil, errors.New("Tier 2 SFTP server lacks posix-rename@openssh.com")
	}
	if err := ctx.Err(); err != nil {
		_ = sshClient.Close()
		_ = sftpClient.Close()
		return nil, err
	}
	session := &Session{SSH: sshClient, SFTP: sftpClient, Root: root, closed: make(chan struct{}), cancel: cancel}
	opened = true
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = session.Close()
			case <-session.closed:
			}
		}()
	}
	return session, nil
}

// DialSSH verifies the configured host key and authenticates without requiring
// SFTP extensions. The caller owns the returned client and its lifetime.
func DialSSH(ctx context.Context, config Config) (*ssh.Client, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	signer, err := readSigner(config.IdentityFile)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: config.ConnectTimeout}
	if config.QuotaVolumeImage != "" {
		// A smaller MSS restored transfers on the affected route.
		dialer.Control = smallSegmentControl
	}
	conn, err := dialer.DialContext(ctx, "tcp", config.Address)
	if err != nil {
		return nil, fmt.Errorf("connect to Tier 2: %w", err)
	}
	stopHandshakeCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopHandshakeCancel()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(config.ConnectTimeout))
	}
	algorithms, err := hostKeyAlgorithms(config.HostKeyAlgorithm)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	sshConfig := &ssh.ClientConfig{
		User:              config.Username,
		Auth:              []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyAlgorithms: algorithms,
		HostKeyCallback: func(_ string, _ net.Addr, key ssh.PublicKey) error {
			return VerifyHostKey(config.HostKeySHA256, key)
		},
		Timeout: config.ConnectTimeout,
	}
	clientConn, channels, requests, err := ssh.NewClientConn(conn, config.Address, sshConfig)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("authenticate to Tier 2: %w", err)
	}
	sshClient := ssh.NewClient(clientConn, channels, requests)
	if err := ctx.Err(); err != nil {
		_ = sshClient.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return sshClient, nil
}

func smallSegmentControl(_, _ string, raw syscall.RawConn) error {
	var socketErr error
	if err := raw.Control(func(fd uintptr) {
		socketErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG, 1200)
		if socketErr == nil {
			socketErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, 60000)
		}
	}); err != nil {
		return err
	}
	return socketErr
}

// A fingerprint identifies a key, not its algorithm. Prefer Ed25519 when the
// operator has not specified the type of the pinned key.
func hostKeyAlgorithms(keyType string) ([]string, error) {
	switch keyType {
	case "":
		return []string{ssh.KeyAlgoED25519, ssh.KeyAlgoECDSA256, ssh.KeyAlgoECDSA384,
			ssh.KeyAlgoECDSA521, ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}, nil
	case ssh.KeyAlgoED25519, ssh.KeyAlgoECDSA256, ssh.KeyAlgoECDSA384, ssh.KeyAlgoECDSA521:
		return []string{keyType}, nil
	case ssh.KeyAlgoRSA:
		return []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}, nil
	default:
		return nil, errors.New("unsupported SSH host-key type")
	}
}

func VerifyHostKey(expected string, key ssh.PublicKey) error {
	if key == nil || !validFingerprint(expected) {
		return errors.New("pinned SHA-256 host-key fingerprint is required")
	}
	digest := sha256.Sum256(key.Marshal())
	fingerprint := "SHA256:" + base64.RawStdEncoding.EncodeToString(digest[:])
	if fingerprint != expected {
		return errors.New("Tier 2 SSH host key does not match the pinned fingerprint")
	}
	return nil
}

func readSigner(filename string) (ssh.Signer, error) {
	fd, err := unix.Open(filename, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), filename)
	defer file.Close()
	var before, after unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil {
		return nil, err
	}
	if before.Mode&unix.S_IFMT != unix.S_IFREG || before.Mode&0077 != 0 ||
		before.Uid != uint32(os.Geteuid()) || before.Nlink != 1 || before.Size <= 0 || before.Size > 1<<20 {
		return nil, errors.New("SSH identity must be a private regular file with permissions 0600 or stricter")
	}
	data, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil {
		return nil, err
	}
	if err := unix.Fstat(fd, &after); err != nil {
		return nil, err
	}
	if int64(len(data)) != before.Size || before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return nil, errors.New("SSH identity changed while being read")
	}
	signer, err := ssh.ParsePrivateKey(data)
	if err != nil {
		return nil, errors.New("SSH identity could not be parsed")
	}
	return signer, nil
}

func validFingerprint(value string) bool {
	if !strings.HasPrefix(value, "SHA256:") {
		return false
	}
	decoded, err := base64.RawStdEncoding.DecodeString(strings.TrimPrefix(value, "SHA256:"))
	return err == nil && len(decoded) == sha256.Size
}
