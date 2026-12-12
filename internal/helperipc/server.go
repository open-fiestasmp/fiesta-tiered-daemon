package helperipc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	ProtocolVersion   = 1
	MaxMessageBytes   = 1 << 20
	MaxPlayers        = 256
	MaxAccessBatch    = 256
	MaxBlocked        = 8192
	MaxLoadedRegions  = 8192
	MaxConnections    = 32
	SnapshotFreshness = 5 * time.Second
)

type Region struct {
	Dimension string `json:"dimension"`
	RegionX   int    `json:"region_x"`
	RegionZ   int    `json:"region_z"`
}

type Player struct {
	Dimension string  `json:"dimension"`
	X         float64 `json:"x"`
	Y         float64 `json:"y"`
	Z         float64 `json:"z"`
	VelocityX float64 `json:"vx"`
	VelocityZ float64 `json:"vz"`
}

type Access struct {
	Region
	LastAccessedMS int64 `json:"last_accessed_ms"`
}

type Backend interface {
	Status(context.Context) (string, error)
	UpdatePlayers(context.Context, []Player, time.Time) ([]Region, error)
	UpdateLoadedRegions(context.Context, []Region, time.Time) error
	RecordAccess(context.Context, []Access) error
	Recall(context.Context, Region) error
	Pin(context.Context, Region) error
}

type Server struct {
	backend Backend
	workers chan struct{}
	clock   func() time.Time
	wg      sync.WaitGroup
}

func NewServer(backend Backend) (*Server, error) {
	if backend == nil {
		return nil, errors.New("helper IPC backend is required")
	}
	return &Server{backend: backend, workers: make(chan struct{}, MaxConnections), clock: time.Now}, nil
}

// ListenSocket creates a private Unix socket. It does not remove stale paths;
// an operator must inspect and remove one only after confirming no service owns it.
func ListenSocket(name string, mode os.FileMode) (*net.UnixListener, error) {
	if !filepath.IsAbs(name) || filepath.Clean(name) != name || mode.Perm()&0o007 != 0 || mode.Perm()&0o600 != 0o600 {
		return nil, errors.New("absolute socket path and owner-readable, owner-writable mode are required")
	}
	parent := filepath.Dir(name)
	info, err := os.Lstat(parent)
	if err != nil {
		return nil, fmt.Errorf("inspect socket directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o022 != 0 {
		return nil, errors.New("socket directory must be a real directory not writable by group or others")
	}
	if _, err := os.Lstat(name); err == nil {
		return nil, errors.New("socket path already exists; inspect it before replacement")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect socket path: %w", err)
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: name, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(name, mode.Perm()); err != nil {
		_ = listener.Close()
		_ = os.Remove(name)
		return nil, fmt.Errorf("set Unix socket permissions: %w", err)
	}
	return listener, nil
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("helper IPC listener is required")
	}
	closed := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = listener.Close()
		case <-closed:
		}
	}()
	defer func() {
		close(closed)
		_ = listener.Close()
		s.wg.Wait()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept helper IPC connection: %w", err)
		}
		select {
		case s.workers <- struct{}{}:
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer func() { <-s.workers }()
				s.handle(conn)
			}()
		default:
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "server busy"})
			_ = conn.Close()
		}
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	reader := bufio.NewReaderSize(conn, MaxMessageBytes+1)
	line, err := reader.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) || len(line) > MaxMessageBytes {
			_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "request too large"})
			return
		}
		_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "request must end with a newline"})
		return
	}
	if len(line) > MaxMessageBytes {
		_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "request too large"})
		return
	}
	var req request
	decoder := json.NewDecoder(strings.NewReader(strings.TrimSuffix(string(line), "\n")))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "invalid request"})
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "request must contain one JSON object"})
		return
	}
	if req.Version != ProtocolVersion {
		_ = writeResponse(conn, response{Version: ProtocolVersion, Error: "unsupported protocol version"})
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	reply, err := s.dispatch(ctx, req)
	if err != nil {
		reply = response{Version: ProtocolVersion, Error: "request rejected"}
	}
	_ = writeResponse(conn, reply)
}

func (s *Server) dispatch(ctx context.Context, req request) (response, error) {
	switch req.Op {
	case "status":
		message, err := s.backend.Status(ctx)
		if err != nil || len(message) > 256 {
			return response{}, errors.New("status unavailable")
		}
		return response{Version: ProtocolVersion, OK: true, Message: message}, nil
	case "players":
		if len(req.Players) > MaxPlayers {
			return response{}, errors.New("invalid player snapshot size")
		}
		at := time.UnixMilli(req.SentAtMS)
		now := s.clock()
		if req.SentAtMS <= 0 || at.After(now.Add(time.Second)) || now.Sub(at) > SnapshotFreshness {
			return response{}, errors.New("player snapshot is stale")
		}
		for _, player := range req.Players {
			if !validDimension(player.Dimension) || !finiteCoordinate(player.X) || !finiteCoordinate(player.Y) || !finiteCoordinate(player.Z) || !finiteVelocity(player.VelocityX) || !finiteVelocity(player.VelocityZ) {
				return response{}, errors.New("invalid player position")
			}
		}
		if req.LoadedRegionsComplete {
			if len(req.LoadedRegions) > MaxLoadedRegions {
				return response{}, errors.New("loaded-region snapshot is too large")
			}
			for _, region := range req.LoadedRegions {
				if !validRegion(region) {
					return response{}, errors.New("invalid loaded-region snapshot")
				}
			}
			if err := s.backend.UpdateLoadedRegions(ctx, req.LoadedRegions, at); err != nil {
				return response{}, errors.New("loaded-region snapshot unavailable")
			}
		} else if len(req.LoadedRegions) != 0 {
			return response{}, errors.New("incomplete loaded-region snapshot contains data")
		}
		blocked, err := s.backend.UpdatePlayers(ctx, req.Players, at)
		if err != nil || len(blocked) > MaxBlocked {
			return response{}, errors.New("player snapshot unavailable")
		}
		for _, region := range blocked {
			if !validRegion(region) {
				return response{}, errors.New("backend returned an invalid region")
			}
		}
		return response{Version: ProtocolVersion, OK: true, BlockedRegions: append([]Region{}, blocked...)}, nil
	case "access":
		if len(req.Regions) > MaxAccessBatch {
			return response{}, errors.New("access batch is too large")
		}
		now := s.clock()
		for _, access := range req.Regions {
			at := time.UnixMilli(access.LastAccessedMS)
			if !validRegion(access.Region) || access.LastAccessedMS <= 0 || at.After(now.Add(time.Second)) || now.Sub(at) > 24*time.Hour {
				return response{}, errors.New("invalid access record")
			}
		}
		if err := s.backend.RecordAccess(ctx, req.Regions); err != nil {
			return response{}, err
		}
		return response{Version: ProtocolVersion, OK: true}, nil
	case "recall", "pin":
		region := Region{Dimension: req.Dimension, RegionX: req.RegionX, RegionZ: req.RegionZ}
		if !validRegion(region) {
			return response{}, errors.New("invalid region")
		}
		if req.Op == "recall" {
			if err := s.backend.Recall(ctx, region); err != nil {
				return response{}, err
			}
			return response{Version: ProtocolVersion, OK: true, Message: "Region recall requested."}, nil
		}
		if err := s.backend.Pin(ctx, region); err != nil {
			return response{}, err
		}
		return response{Version: ProtocolVersion, OK: true, Message: "Region pinned."}, nil
	default:
		return response{}, errors.New("unsupported operation")
	}
}

func writeResponse(writer io.Writer, value response) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data)+1 > MaxMessageBytes {
		return errors.New("response exceeds the size limit")
	}
	if _, err := writer.Write(append(data, '\n')); err != nil {
		return err
	}
	return nil
}

func validRegion(region Region) bool {
	return validDimension(region.Dimension) && region.RegionX >= -58594 && region.RegionX <= 58594 && region.RegionZ >= -58594 && region.RegionZ <= 58594
}

func validDimension(value string) bool {
	return value == "overworld" || value == "nether" || value == "end"
}

func finiteCoordinate(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && math.Abs(value) <= 30_000_000
}

func finiteVelocity(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && math.Abs(value) <= 1000
}

type request struct {
	Version               int      `json:"v"`
	Op                    string   `json:"op"`
	SentAtMS              int64    `json:"sent_at_ms,omitempty"`
	Players               []Player `json:"players,omitempty"`
	LoadedRegions         []Region `json:"loaded_regions,omitempty"`
	LoadedRegionsComplete bool     `json:"loaded_regions_complete,omitempty"`
	Regions               []Access `json:"regions,omitempty"`
	Dimension             string   `json:"dimension,omitempty"`
	RegionX               int      `json:"region_x,omitempty"`
	RegionZ               int      `json:"region_z,omitempty"`
}

type response struct {
	Version        int      `json:"v"`
	OK             bool     `json:"ok"`
	Error          string   `json:"error,omitempty"`
	Message        string   `json:"message,omitempty"`
	BlockedRegions []Region `json:"blocked_regions"`
}
