package sftptransport

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func TestCloseAndCancelStalledSFTP(t *testing.T) {
	for _, cancelFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "close", true: "cancel"}[cancelFirst], func(t *testing.T) {
			identity, _ := writeTestKey(t, "client")
			_, host := writeTestKey(t, "host")
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			release := make(chan struct{})
			requested := make(chan struct{})
			defer close(release)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				config := &ssh.ServerConfig{NoClientAuth: true}
				config.AddHostKey(host)
				server, channels, requests, err := ssh.NewServerConn(conn, config)
				if err != nil {
					_ = conn.Close()
					return
				}
				defer server.Close()
				go ssh.DiscardRequests(requests)
				for request := range channels {
					if request.ChannelType() != "session" {
						_ = request.Reject(ssh.UnknownChannelType, "unsupported")
						continue
					}
					channel, messages, err := request.Accept()
					if err != nil {
						return
					}
					go func() {
						for message := range messages {
							var payload struct{ Name string }
							ok := message.Type == "subsystem" &&
								ssh.Unmarshal(message.Payload, &payload) == nil && payload.Name == "sftp"
							_ = message.Reply(ok, nil)
							if !ok {
								continue
							}
							var init [9]byte
							if _, err := io.ReadFull(channel, init[:]); err != nil {
								return
							}
							version := []byte{2, 0, 0, 0, 3}
							for _, ext := range []string{"fsync@openssh.com", "posix-rename@openssh.com"} {
								for _, value := range []string{ext, "1"} {
									version = binary.BigEndian.AppendUint32(version, uint32(len(value)))
									version = append(version, value...)
								}
							}
							packet := binary.BigEndian.AppendUint32(nil, uint32(len(version)))
							_, _ = channel.Write(append(packet, version...))
							var length [4]byte
							if _, err := io.ReadFull(channel, length[:]); err != nil {
								return
							}
							size := binary.BigEndian.Uint32(length[:])
							if size > 4096 {
								return
							}
							if _, err := io.CopyN(io.Discard, channel, int64(size)); err != nil {
								return
							}
							close(requested)
							<-release
							_ = channel.Close()
							return
						}
					}()
				}
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := Config{Address: listener.Addr().String(), Username: "test", IdentityFile: identity,
				HostKeySHA256: ssh.FingerprintSHA256(host.PublicKey()), Root: "/tier2", ConnectTimeout: 3 * time.Second}
			session, err := Dial(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			pending := make(chan struct{})
			go func() {
				_, _ = session.SFTP.Lstat("/tier2/pending")
				close(pending)
			}()
			select {
			case <-requested:
			case <-time.After(3 * time.Second):
				t.Fatal("SFTP request did not reach the stalled server")
			}
			if cancelFirst {
				cancel()
			}
			closed := make(chan struct{})
			go func() {
				_ = session.Close()
				close(closed)
			}()
			for _, done := range []<-chan struct{}{closed, pending} {
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("stalled SFTP request did not terminate")
				}
			}
		})
	}
}
