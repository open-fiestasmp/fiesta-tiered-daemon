// Package testutil provides loopback-only fixtures for integration tests.
package testutil

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"golang.org/x/crypto/ssh"
)

// SSHServer serves exec requests on loopback with ephemeral keys.
func SSHServer(t testing.TB, root string, execute func(string) (string, uint32)) sftptransport.Config {
	t.Helper()
	key := func() (ed25519.PrivateKey, ssh.Signer) {
		_, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		signer, err := ssh.NewSignerFromKey(private)
		if err != nil {
			t.Fatal(err)
		}
		return private, signer
	}
	_, host := key()
	private, client := key()
	der, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	identity := filepath.Join(t.TempDir(), "identity")
	if err := os.WriteFile(identity, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
		if !bytes.Equal(key.Marshal(), client.PublicKey().Marshal()) {
			return nil, fmt.Errorf("untrusted test client")
		}
		return nil, nil
	}}
	config.AddHostKey(host)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				server, channels, requests, err := ssh.NewServerConn(conn, config)
				if err != nil {
					_ = conn.Close()
					return
				}
				defer server.Close()
				go ssh.DiscardRequests(requests)
				for incoming := range channels {
					if incoming.ChannelType() != "session" {
						_ = incoming.Reject(ssh.UnknownChannelType, "unsupported")
						continue
					}
					channel, requests, err := incoming.Accept()
					if err != nil {
						continue
					}
					go func() {
						defer channel.Close()
						for request := range requests {
							var payload struct{ Command string }
							if request.Type != "exec" || ssh.Unmarshal(request.Payload, &payload) != nil {
								_ = request.Reply(false, nil)
								continue
							}
							_ = request.Reply(true, nil)
							output, status := execute(payload.Command)
							_, _ = channel.Write([]byte(output))
							_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Status uint32 }{status}))
							return
						}
					}()
				}
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		wg.Wait()
	})
	return sftptransport.Config{Address: listener.Addr().String(), Username: "test", IdentityFile: identity,
		HostKeySHA256: ssh.FingerprintSHA256(host.PublicKey()), Root: root, ConnectTimeout: 3 * time.Second}
}

// QuotaServer emulates the fixed read-only commands of the quota collector.
func QuotaServer(t testing.TB, account string, limit int64) sftptransport.Config {
	return QuotaServerWithUsage(t, account, limit, 1024)
}

func QuotaServerWithUsage(t testing.TB, account string, limit, used int64) sftptransport.Config {
	t.Helper()
	root := strings.TrimSuffix(account, "/") + "/regions"
	return SSHServer(t, root, func(command string) (string, uint32) {
		switch {
		case strings.Contains(command, "'/usr/bin/realpath'"):
			if strings.HasSuffix(command, "'"+root+"'") {
				return root + "\n", 0
			}
			return account + "\n", 0
		case strings.Contains(command, "'inspect-internal'"):
			return "256\n", 0
		case strings.Contains(command, "'subvolume' 'list'"):
			return "", 0
		case strings.Contains(command, "'subvolume' 'show'"):
			return "Subvolume ID: 256\n", 0
		case strings.Contains(command, "'/usr/bin/stat'"):
			return "2049:256\n", 0
		case strings.Contains(command, "'quota' 'status'"):
			return fmt.Sprintf("Quotas on %s:\n Enabled: yes\n Mode: squota\n Inconsistent: no\n Override limits: no\n", account), 0
		case strings.Contains(command, "'qgroup' 'show'"):
			return fmt.Sprintf("qgroupid rfer excl max_rfer max_excl\n0/256 %d %d %d none %s\n", used, used, limit, account), 0
		case strings.Contains(command, "'/usr/bin/cat'"):
			return "1 0 0:1 / / rw - btrfs /dev/test rw\n", 0
		default:
			return "", 1
		}
	})
}
