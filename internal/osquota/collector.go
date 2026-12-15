package osquota

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type CommandRunner interface {
	Run(context.Context, string, ...string) ([]byte, error)
}

type ExecRunner struct{}

const (
	btrfsCommand = "/usr/bin/btrfs"
	statCommand  = "/usr/bin/stat"
)

func (ExecRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).Output()
}

func CollectBtrfsSimpleQuota(ctx context.Context, runner CommandRunner, subvolumePath string, expectedLimit int64) (Proof, error) {
	return collectBtrfsSimpleQuota(ctx, runner, subvolumePath, expectedLimit, func() error {
		return verifySubvolumePath(subvolumePath)
	})
}

func collectBtrfsSimpleQuota(ctx context.Context, runner CommandRunner, subvolumePath string, expectedLimit int64, verifyPath func() error) (Proof, error) {
	if runner == nil || !filepath.IsAbs(subvolumePath) || filepath.Clean(subvolumePath) != subvolumePath || subvolumePath == "/" || expectedLimit <= 0 {
		return Proof{}, errors.New("runner, isolated subvolume path, and positive limit are required")
	}
	if err := ctx.Err(); err != nil {
		return Proof{}, err
	}
	if err := verifyPath(); err != nil {
		return Proof{}, err
	}

	before, beforeDevice, err := collectSubvolume(ctx, runner, subvolumePath)
	if err != nil {
		return Proof{}, err
	}
	status, err := runner.Run(ctx, btrfsCommand, "quota", "status", subvolumePath)
	if err != nil {
		return Proof{}, fmt.Errorf("read Btrfs quota status: %w", err)
	}
	qgroups, err := runner.Run(ctx, btrfsCommand, "qgroup", "show", "--raw", "-r", "-e", subvolumePath)
	if err != nil {
		return Proof{}, fmt.Errorf("read Btrfs quota groups: %w", err)
	}
	if err := verifyPath(); err != nil {
		return Proof{}, err
	}
	after, afterDevice, err := collectSubvolume(ctx, runner, subvolumePath)
	if err != nil {
		return Proof{}, err
	}
	if before != after || beforeDevice != afterDevice {
		return Proof{}, errors.New("quota subvolume identity changed during measurement")
	}
	if err := ctx.Err(); err != nil {
		return Proof{}, err
	}
	return ParseBtrfsSimpleQuota(string(status), string(qgroups), before, expectedLimit, time.Now().UTC())
}

func verifySubvolumePath(subvolumePath string) error {
	current := string(os.PathSeparator)
	parts := strings.Split(strings.TrimPrefix(subvolumePath, current), current)
	for i, part := range parts {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			return fmt.Errorf("inspect quota path component: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return errors.New("quota path must not traverse symlinks")
		}
		if i < len(parts)-1 && !info.IsDir() {
			return errors.New("quota path parent is not a directory")
		}
		if i == len(parts)-1 && !info.IsDir() {
			return errors.New("quota path is not a directory")
		}
	}
	return nil
}

func collectSubvolume(ctx context.Context, runner CommandRunner, subvolumePath string) (Subvolume, string, error) {
	rootID, err := runner.Run(ctx, btrfsCommand, "inspect-internal", "rootid", subvolumePath)
	if err != nil {
		return Subvolume{}, "", fmt.Errorf("read Btrfs root ID: %w", err)
	}
	show, err := runner.Run(ctx, btrfsCommand, "subvolume", "show", subvolumePath)
	if err != nil {
		return Subvolume{}, "", fmt.Errorf("inspect Btrfs subvolume: %w", err)
	}
	deviceInode, err := runner.Run(ctx, statCommand, "-c", "%d:%i", "--", subvolumePath)
	if err != nil {
		return Subvolume{}, "", fmt.Errorf("inspect quota subvolume root: %w", err)
	}
	device, inode, ok := strings.Cut(strings.TrimSpace(string(deviceInode)), ":")
	if !ok || device == "" {
		return Subvolume{}, "", errors.New("quota subvolume device/inode output is invalid")
	}
	if _, err := strconv.ParseUint(device, 10, 64); err != nil {
		return Subvolume{}, "", errors.New("quota subvolume device output is invalid")
	}
	subvolume, err := ParseBtrfsSubvolume(subvolumePath, string(rootID), string(show), inode)
	if err != nil {
		return Subvolume{}, "", err
	}
	return subvolume, device, nil
}
