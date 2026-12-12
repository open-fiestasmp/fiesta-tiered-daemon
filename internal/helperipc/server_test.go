package helperipc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestResponseFitsMaximumBlockedRegionSet(t *testing.T) {
	regions := make([]Region, MaxBlocked)
	for i := range regions {
		regions[i] = Region{Dimension: "overworld", RegionX: i - MaxBlocked/2, RegionZ: MaxBlocked/2 - i}
	}
	var output bytes.Buffer
	if err := writeResponse(&output, response{Version: ProtocolVersion, OK: true, BlockedRegions: regions}); err != nil {
		t.Fatal(err)
	}
	if output.Len() > MaxMessageBytes {
		t.Fatalf("response size = %d, exceeds %d-byte protocol limit", output.Len(), MaxMessageBytes)
	}
}

type testBackend struct {
	mu       sync.Mutex
	players  []Player
	loaded   []Region
	access   []Access
	recalled []Region
	pinned   []Region
	err      error
}

func (b *testBackend) Status(context.Context) (string, error) {
	return "prototype ready", b.err
}

func (b *testBackend) UpdatePlayers(_ context.Context, players []Player, _ time.Time) ([]Region, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.players = append([]Player(nil), players...)
	return []Region{{Dimension: "nether", RegionX: -1, RegionZ: 2}}, b.err
}

func (b *testBackend) UpdateLoadedRegions(_ context.Context, regions []Region, _ time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loaded = append([]Region(nil), regions...)
	return b.err
}

func (b *testBackend) RecordAccess(_ context.Context, access []Access) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.access = append([]Access(nil), access...)
	return b.err
}

func (b *testBackend) Recall(_ context.Context, region Region) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recalled = append(b.recalled, region)
	return b.err
}

func (b *testBackend) Pin(_ context.Context, region Region) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pinned = append(b.pinned, region)
	return b.err
}

func TestUnixSocketStatusAndPlayerProtocol(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "helper.sock")
	listener, err := ListenSocket(socket, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	backend := &testBackend{}
	server, err := NewServer(backend)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(ctx, listener) }()

	status := exchangeUnix(t, socket, `{"v":1,"op":"status"}`)
	if !status.OK || status.Message != "prototype ready" {
		t.Fatalf("status response = %#v", status)
	}
	if len(status.BlockedRegions) != 0 {
		t.Fatalf("status response unexpectedly contains blocked regions: %#v", status.BlockedRegions)
	}

	sentAt := time.Now().UnixMilli()
	players := exchangeUnix(t, socket, fmt.Sprintf(`{"v":1,"op":"players","sent_at_ms":%d,"players":[{"dimension":"overworld","x":12,"y":64,"z":-24,"vx":1.5,"vz":-2}],"loaded_regions_complete":true,"loaded_regions":[{"dimension":"overworld","region_x":0,"region_z":-1}]}`, sentAt))
	if !players.OK || len(players.BlockedRegions) != 1 || players.BlockedRegions[0] != (Region{Dimension: "nether", RegionX: -1, RegionZ: 2}) {
		t.Fatalf("player response = %#v", players)
	}
	if len(backend.players) != 1 || backend.players[0].X != 12 || backend.players[0].VelocityZ != -2 {
		t.Fatalf("player snapshot received by backend = %#v", backend.players)
	}
	if len(backend.loaded) != 1 || backend.loaded[0] != (Region{Dimension: "overworld", RegionX: 0, RegionZ: -1}) {
		t.Fatalf("loaded-region snapshot received by backend = %#v", backend.loaded)
	}

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("helper socket server did not stop after cancellation")
	}
}

func TestDispatchRejectsInvalidOrStalePlayerData(t *testing.T) {
	server, err := NewServer(&testBackend{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	server.clock = func() time.Time { return now }
	for name, req := range map[string]request{
		"stale":                      {Version: ProtocolVersion, Op: "players", SentAtMS: now.Add(-6 * time.Second).UnixMilli()},
		"nan":                        {Version: ProtocolVersion, Op: "players", SentAtMS: now.UnixMilli(), Players: []Player{{Dimension: "overworld", X: math.NaN()}}},
		"dimension":                  {Version: ProtocolVersion, Op: "players", SentAtMS: now.UnixMilli(), Players: []Player{{Dimension: "world", X: 0}}},
		"loaded region":              {Version: ProtocolVersion, Op: "players", SentAtMS: now.UnixMilli(), LoadedRegionsComplete: true, LoadedRegions: []Region{{Dimension: "world"}}},
		"partial loaded region data": {Version: ProtocolVersion, Op: "players", SentAtMS: now.UnixMilli(), LoadedRegions: []Region{{Dimension: "overworld"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := server.dispatch(context.Background(), req); err == nil {
				t.Fatal("invalid player snapshot accepted")
			}
		})
	}
}

func TestDispatchPinsAndRecallsOnlyValidRegions(t *testing.T) {
	backend := &testBackend{}
	server, err := NewServer(backend)
	if err != nil {
		t.Fatal(err)
	}
	region := Region{Dimension: "end", RegionX: -12, RegionZ: 9}
	for _, op := range []string{"pin", "recall"} {
		if _, err := server.dispatch(context.Background(), request{Version: ProtocolVersion, Op: op, Dimension: region.Dimension, RegionX: region.RegionX, RegionZ: region.RegionZ}); err != nil {
			t.Fatalf("%s valid region: %v", op, err)
		}
	}
	if _, err := server.dispatch(context.Background(), request{Version: ProtocolVersion, Op: "pin", Dimension: "end", RegionX: 58595}); err == nil {
		t.Fatal("out-of-world region coordinate accepted")
	}
	if len(backend.pinned) != 1 || backend.pinned[0] != region || len(backend.recalled) != 1 || backend.recalled[0] != region {
		t.Fatalf("backend pin/recall records = %#v / %#v", backend.pinned, backend.recalled)
	}
}

func TestSocketRejectsExistingPathAndUnsafePermissions(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "helper.sock")
	listener, err := ListenSocket(path, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := ListenSocket(path, 0o600); err == nil {
		t.Fatal("existing socket path replaced")
	}
	if _, err := ListenSocket(filepath.Join(dir, "unsafe.sock"), 0o666); err == nil {
		t.Fatal("world-accessible socket permissions accepted")
	}
}

func TestHandleRejectsOversizedLineAndUnknownFields(t *testing.T) {
	server, err := NewServer(&testBackend{})
	if err != nil {
		t.Fatal(err)
	}
	for name, payload := range map[string]string{
		"oversized": strings.Repeat("x", MaxMessageBytes+10) + "\n",
		"unknown":   `{"v":1,"op":"status","secret":"value"}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			serverConn, clientConn := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				server.handle(serverConn)
			}()
			go func() {
				_, _ = clientConn.Write([]byte(payload))
			}()
			_ = clientConn.SetReadDeadline(time.Now().Add(3 * time.Second))
			line, readErr := bufio.NewReader(clientConn).ReadString('\n')
			if readErr != nil {
				t.Fatal(readErr)
			}
			var reply response
			if err := json.Unmarshal([]byte(line), &reply); err != nil {
				t.Fatal(err)
			}
			if reply.OK || reply.Error == "" {
				t.Fatalf("unsafe request response = %#v", reply)
			}
			_ = clientConn.Close()
			<-done
		})
	}
}

func TestBackendErrorsAreNotExposed(t *testing.T) {
	backend := &testBackend{err: errors.New("private remote details")}
	server, err := NewServer(backend)
	if err != nil {
		t.Fatal(err)
	}
	connServer, connClient := net.Pipe()
	go server.handle(connServer)
	_, _ = connClient.Write([]byte(`{"v":1,"op":"status"}` + "\n"))
	_ = connClient.SetReadDeadline(time.Now().Add(3 * time.Second))
	var reply response
	if err := json.NewDecoder(connClient).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	if reply.Error != "request rejected" || strings.Contains(reply.Error, "private") {
		t.Fatalf("backend error leaked: %#v", reply)
	}
	_ = connClient.Close()
}

func exchangeUnix(t *testing.T, socket, payload string) response {
	t.Helper()
	conn, err := net.DialTimeout("unix", socket, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := fmt.Fprintln(conn, payload); err != nil {
		t.Fatal(err)
	}
	var reply response
	if err := json.NewDecoder(conn).Decode(&reply); err != nil {
		t.Fatal(err)
	}
	return reply
}
