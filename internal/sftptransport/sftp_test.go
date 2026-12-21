package sftptransport

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/sys/unix"
)

func TestVerifyHostKeyPinsExactKey(t *testing.T) {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	expected := "SHA256:" + fingerprintBody(signer.PublicKey())
	if err := VerifyHostKey(expected, signer.PublicKey()); err != nil {
		t.Fatalf("pinned key rejected: %v", err)
	}
	_, otherPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	other, err := ssh.NewSignerFromKey(otherPrivate)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyHostKey(expected, other.PublicKey()); err == nil {
		t.Fatal("accepted an unpinned host key")
	}
}

func TestSmallSegmentControl(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dialer := net.Dialer{Control: smallSegmentControl, Timeout: 3 * time.Second}
	conn, err := dialer.DialContext(context.Background(), "tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var mss int
	var userTimeout int
	var socketErr error
	if err := raw.Control(func(fd uintptr) {
		mss, socketErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG)
		if socketErr == nil {
			userTimeout, socketErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
		}
	}); err != nil || socketErr != nil || mss <= 0 || mss > 1200 {
		t.Fatalf("negotiated MSS %d, control error %v, socket error %v", mss, err, socketErr)
	}
	if userTimeout != 60000 {
		t.Fatalf("TCP user timeout = %d, want 60000 ms", userTimeout)
	}
}

func TestValidateRequiresCompletePinnedConfiguration(t *testing.T) {
	cfg := Config{
		Address:        "storage.example.invalid:22",
		Username:       "fiesta",
		IdentityFile:   "/run/secrets/tier2-key",
		HostKeySHA256:  "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		Root:           "/srv/fiesta/regions",
		ConnectTimeout: 5 * time.Second,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	cfg.HostKeySHA256 = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("accepted configuration without pinned host key")
	}
	cfg.HostKeySHA256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	cfg.Root = "/srv/fiesta/../world"
	if err := cfg.Validate(); err == nil {
		t.Fatal("accepted a parent traversal in remote root")
	}
}

func TestReadSignerRejectsSymlinkAndLoosePermissions(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "key")
	if err := os.WriteFile(keyPath, []byte("not a key"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(keyPath, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readSigner(keyPath); err == nil {
		t.Fatal("accepted a group/world-readable identity")
	}
	link := filepath.Join(dir, "key-link")
	if err := os.Symlink(keyPath, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readSigner(link); err == nil {
		t.Fatal("accepted an identity symlink")
	}
}

func TestReadSignerRejectsHardlinksAndNonRegularFiles(t *testing.T) {
	key, _ := writeTestKey(t, "identity")
	link := key + ".link"
	if err := os.Link(key, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readSigner(key); err == nil {
		t.Fatal("accepted a multiply linked identity")
	}
	fifo := filepath.Join(t.TempDir(), "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readSigner(fifo); err == nil {
		t.Fatal("accepted a FIFO identity")
	}
}

func TestDialPinsHostAndRejectsServerWithoutFsync(t *testing.T) {
	clientKey, clientSigner := writeTestKey(t, "client")
	_, hostSigner := writeTestKey(t, "host")
	address, stop := testSSHServer(t, clientSigner.PublicKey(), hostSigner)
	defer stop()
	cfg := Config{
		Address:        address,
		Username:       "fiesta-test",
		IdentityFile:   clientKey,
		HostKeySHA256:  ssh.FingerprintSHA256(hostSigner.PublicKey()),
		Root:           "/tier2",
		ConnectTimeout: 3 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := Dial(ctx, cfg); err == nil || !strings.Contains(err.Error(), "fsync@openssh.com") {
		t.Fatalf("Dial error = %v, want fail-closed fsync requirement", err)
	}
	cfg.HostKeySHA256 = ssh.FingerprintSHA256(clientSigner.PublicKey())
	if _, err := Dial(ctx, cfg); err == nil || !strings.Contains(err.Error(), "pinned fingerprint") {
		t.Fatalf("Dial error = %v, want host-key pin rejection", err)
	}
}

func TestDialSelectsPinnedHostKeyOnMultiKeyServer(t *testing.T) {
	clientKey, clientSigner := writeTestKey(t, "client")
	_, ed25519Signer := writeTestKey(t, "ed25519")
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecdsaSigner, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	address, stop := testSSHServer(t, clientSigner.PublicKey(), ecdsaSigner, ed25519Signer)
	defer stop()
	cfg := Config{Address: address, Username: "test", IdentityFile: clientKey, Root: "/tier2",
		HostKeySHA256: ssh.FingerprintSHA256(ed25519Signer.PublicKey()), ConnectTimeout: 3 * time.Second}
	for _, tc := range []struct{ algorithm, fingerprint string }{
		{"", ssh.FingerprintSHA256(ed25519Signer.PublicKey())},
		{ssh.KeyAlgoED25519, ssh.FingerprintSHA256(ed25519Signer.PublicKey())},
		{ssh.KeyAlgoECDSA256, ssh.FingerprintSHA256(ecdsaSigner.PublicKey())},
	} {
		cfg.HostKeyAlgorithm, cfg.HostKeySHA256 = tc.algorithm, tc.fingerprint
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		client, err := DialSSH(ctx, cfg)
		cancel()
		if err != nil {
			t.Fatalf("algorithm %q: %v", tc.algorithm, err)
		}
		_ = client.Close()
	}
	cfg.HostKeyAlgorithm = ssh.KeyAlgoED25519
	cfg.HostKeySHA256 = ssh.FingerprintSHA256(ecdsaSigner.PublicKey())
	if client, err := DialSSH(context.Background(), cfg); err == nil {
		_ = client.Close()
		t.Fatal("accepted a fingerprint for a different host key")
	}
	cfg.HostKeyAlgorithm = "ssh-dss"
	if err := cfg.Validate(); err == nil {
		t.Fatal("accepted an unsupported host-key algorithm")
	}
}

func fingerprintBody(key ssh.PublicKey) string {
	return ssh.FingerprintSHA256(key)[len("SHA256:"):]
}

func writeTestKey(t *testing.T, name string) (string, ssh.Signer) {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(filename, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return filename, signer
}

func testSSHServer(t *testing.T, clientKey ssh.PublicKey, hostKeys ...ssh.Signer) (string, func()) {
	t.Helper()
	root := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverConfig := &ssh.ServerConfig{PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		if bytes.Equal(key.Marshal(), clientKey.Marshal()) {
			return &ssh.Permissions{}, nil
		}
		return nil, errors.New("untrusted client key")
	}}
	for _, hostKey := range hostKeys {
		serverConfig.AddHostKey(hostKey)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveTestSSH(conn, serverConfig, root)
		}
	}()
	return listener.Addr().String(), func() {
		_ = listener.Close()
		<-done
	}
}

func serveTestSSH(conn net.Conn, config *ssh.ServerConfig, root string) {
	server, chans, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		_ = conn.Close()
		return
	}
	defer server.Close()
	go ssh.DiscardRequests(requests)
	for channelRequest := range chans {
		if channelRequest.ChannelType() != "session" {
			_ = channelRequest.Reject(ssh.UnknownChannelType, "unsupported")
			continue
		}
		channel, channelRequests, err := channelRequest.Accept()
		if err != nil {
			continue
		}
		go func() {
			defer channel.Close()
			for request := range channelRequests {
				if request.Type != "subsystem" {
					_ = request.Reply(false, nil)
					continue
				}
				var payload struct{ Name string }
				if err := ssh.Unmarshal(request.Payload, &payload); err != nil || payload.Name != "sftp" {
					_ = request.Reply(false, nil)
					continue
				}
				if err := request.Reply(true, nil); err != nil {
					return
				}
				service, err := sftp.NewServer(channel, sftp.WithServerWorkingDirectory(root))
				if err == nil {
					_ = service.Serve()
					_ = service.Close()
				}
				return
			}
		}()
	}
}
