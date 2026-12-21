package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/tierdaemon"
)

func TestPrivateConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "runtime.json")
	write := func(data string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	for _, input := range []string{`{"unknown":true}`, `{} {}`, `{`} {
		write(input, 0600)
		if _, err := readConfig(path); err == nil {
			t.Fatalf("accepted %q", input)
		}
	}
	write(`{"allow_pilot":true,"min_free_bytes":16106127360}`, 0644)
	if _, err := readConfig(path); err == nil {
		t.Fatal("accepted public config")
	}
	write(`{"allow_pilot":true,"min_free_bytes":16106127360}`, 0600)
	cfg, err := readConfig(path)
	if err != nil || !cfg.AllowPilot || cfg.MinFreeBytes != 15<<30 {
		t.Fatalf("config: %+v %v", cfg, err)
	}
	if cfg.Automatic != nil || cfg.AllowRetirement {
		t.Fatal("automatic transfers or retirement enabled by default")
	}
	write(`{"allow_pilot":true,"allow_retirement":true}`, 0600)
	cfg, err = readConfig(path)
	if err != nil || !cfg.AllowRetirement {
		t.Fatalf("retirement config: %v", err)
	}
	write(`{"tier2_limit_bytes":80000000000}`, 0600)
	cfg, err = readConfig(path)
	if err != nil || cfg.Tier2LimitBytes != 80_000_000_000 || cfg.AllowPilot {
		t.Fatalf("quota config: %+v %v", cfg, err)
	}
	write(`{"allow_pilot":true,"allow_retirement":true,"automatic":{"target_free_bytes":17179869184,"interval_seconds":900,"retire_retained":true}}`, 0600)
	cfg, err = readConfig(path)
	if err != nil || cfg.Automatic == nil || cfg.Automatic.TargetFreeBytes != 16<<30 || cfg.Automatic.IntervalSeconds != 900 || !cfg.Automatic.RetireRetained {
		t.Fatalf("automatic config: %+v %v", cfg.Automatic, err)
	}
	write(`{"automatic":{"unexpected":true}}`, 0600)
	if _, err := readConfig(path); err == nil {
		t.Fatal("accepted unknown automatic option")
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readConfig(link); err == nil {
		t.Fatal("accepted symlink")
	}
}

func TestPilotControlSocket(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "tier-control.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		var key index.Key
		if err = json.NewDecoder(conn).Decode(&key); err == nil && key.Dimension != "nether" {
			err = os.ErrInvalid
		}
		if err == nil {
			err = json.NewEncoder(conn).Encode(response{State: index.Warm, StoredBytes: 8192})
		}
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out bytes.Buffer
	if err := pilot(ctx, dir, index.Key{Dimension: "nether"}, &out); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var reply response
	if err := json.Unmarshal(out.Bytes(), &reply); err != nil || reply.State != index.Warm {
		t.Fatalf("reply %q: %v", out.String(), err)
	}
	if err := os.Chmod(path, 0660); err != nil {
		t.Fatal(err)
	}
	if err := pilot(ctx, dir, index.Key{}, &out); err == nil {
		t.Fatal("accepted non-private socket")
	}
}

func TestPlanControlSocket(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "tier-control.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		var request planRequest
		if err = json.NewDecoder(conn).Decode(&request); err == nil && request.TargetFreeBytes != 42<<30 {
			err = os.ErrInvalid
		}
		if err == nil {
			err = json.NewEncoder(conn).Encode(response{Plan: &tierdaemon.Plan{TargetFreeBytes: request.TargetFreeBytes}})
		}
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out bytes.Buffer
	if err := controlRequest(ctx, dir, planRequest{TargetFreeBytes: 42 << 30}, &out); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var reply response
	if err := json.Unmarshal(out.Bytes(), &reply); err != nil || reply.Plan == nil || reply.Plan.TargetFreeBytes != 42<<30 {
		t.Fatalf("plan reply %q: %v", out.String(), err)
	}
}
