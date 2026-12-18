// fiesta-tier-quota-check verifies the remote account's enforced storage cap.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"golang.org/x/sys/unix"
)

type config struct {
	Address           string `json:"address"`
	Username          string `json:"username"`
	IdentityFile      string `json:"identity_file"`
	HostKeySHA256     string `json:"host_key_sha256"`
	HostKeyAlgorithm  string `json:"host_key_algorithm"`
	QuotaVolumeImage  string `json:"quota_volume_image"`
	QuotaDriverSHA256 string `json:"quota_driver_sha256"`
	AccountRoot       string `json:"account_root"`
	TierRoot          string `json:"tier_root"`
	Tier2LimitBytes   int64  `json:"tier2_limit_bytes"`
}

func readConfig(filename string) (config, error) {
	var cfg config
	if !filepath.IsAbs(filename) || filepath.Clean(filename) != filename {
		return cfg, errors.New("config must be a clean absolute path")
	}
	fd, err := unix.Open(filename, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return cfg, errors.New("cannot open private config")
	}
	file := os.NewFile(uintptr(fd), filename)
	defer file.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return cfg, errors.New("config must be an owned private regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, 16*1024+1))
	if err != nil || len(data) > 16*1024 {
		return cfg, errors.New("config is unreadable or too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return config{}, errors.New("invalid quota config")
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return config{}, errors.New("quota config has trailing data")
	}
	return cfg, nil
}

func check(ctx context.Context, filename string, output io.Writer) error {
	cfg, err := readConfig(filename)
	if err != nil {
		return err
	}
	transport := sftptransport.Config{
		Address: cfg.Address, Username: cfg.Username, IdentityFile: cfg.IdentityFile,
		HostKeySHA256: cfg.HostKeySHA256, Root: cfg.TierRoot, ConnectTimeout: 5 * time.Second,
		HostKeyAlgorithm: cfg.HostKeyAlgorithm, QuotaVolumeImage: cfg.QuotaVolumeImage, QuotaDriverSHA256: cfg.QuotaDriverSHA256,
	}
	limits, err := index.Tier2LimitsFor(cfg.Tier2LimitBytes)
	if err != nil {
		return err
	}
	proof, err := osquota.CollectRemoteQuota(ctx, transport, cfg.AccountRoot, limits.Hard)
	if err != nil {
		return fmt.Errorf("remote quota could not be verified: %w", err)
	}
	return json.NewEncoder(output).Encode(struct {
		Verified      bool      `json:"verified"`
		LimitBytes    int64     `json:"limit_bytes"`
		UsedBytes     int64     `json:"used_bytes"`
		ExternalBytes int64     `json:"external_bytes"`
		MeasuredAt    time.Time `json:"measured_at"`
	}{true, proof.LimitBytes(), proof.UsedBytes(), proof.ExternalBytes(), proof.MeasuredAt()})
}

func main() {
	filename := flag.String("config", "", "absolute path to the private quota config")
	flag.Parse()
	if flag.NArg() != 0 || *filename == "" {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if err := check(ctx, *filename, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
