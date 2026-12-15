package osquota

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftptransport"
	"golang.org/x/crypto/ssh"
)

// CollectRemoteBtrfsSimpleQuota checks the dedicated account subvolume over
// pinned SSH. All managed storage, including the Tier 2 root, must live in it.
func CollectRemoteBtrfsSimpleQuota(ctx context.Context, config sftptransport.Config, accountRoot string, limit int64) (Proof, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if !path.IsAbs(accountRoot) || path.Clean(accountRoot) != accountRoot || accountRoot == "/" ||
		(config.Root != accountRoot && !strings.HasPrefix(config.Root, accountRoot+"/")) {
		return Proof{}, errors.New("remote account subvolume must contain the Tier 2 root")
	}
	client, err := sftptransport.DialSSH(ctx, config)
	if err != nil {
		return Proof{}, err
	}
	defer client.Close()
	stop := context.AfterFunc(ctx, func() { _ = client.Close() })
	defer stop()
	runner := remoteRunner{client: client}
	verify := func() error {
		for _, root := range []string{accountRoot, config.Root} {
			resolved, err := runner.Run(ctx, "/usr/bin/realpath", "-e", "--", root)
			if err != nil || strings.TrimSpace(string(resolved)) != root {
				return errors.New("remote quota path is missing or traverses a symlink")
			}
		}
		accountID, err := runner.Run(ctx, btrfsCommand, "inspect-internal", "rootid", accountRoot)
		if err != nil {
			return err
		}
		tierID, err := runner.Run(ctx, btrfsCommand, "inspect-internal", "rootid", config.Root)
		if err != nil || !bytes.Equal(bytes.TrimSpace(accountID), bytes.TrimSpace(tierID)) {
			return errors.New("remote Tier 2 root is outside the account subvolume")
		}
		nested, err := runner.Run(ctx, btrfsCommand, "subvolume", "list", "-o", accountRoot)
		if err != nil || len(bytes.TrimSpace(nested)) != 0 {
			return errors.New("remote account contains nested subvolumes or cannot be inspected")
		}
		mounts, err := runner.Run(ctx, "/usr/bin/cat", "/proc/self/mountinfo")
		if err != nil {
			return fmt.Errorf("inspect remote mounts: %w", err)
		}
		return rejectNestedMounts(string(mounts), accountRoot)
	}
	proof, err := collectBtrfsSimpleQuota(ctx, runner, accountRoot, limit, verify)
	if err != nil {
		return Proof{}, err
	}
	if err := ctx.Err(); err != nil {
		return Proof{}, err
	}
	proof.authority = config.Authority()
	proof.tierRoot = config.Root
	return proof, nil
}

type remoteRunner struct{ client *ssh.Client }

func (r remoteRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// SSH exec requests pass a shell command to the remote server.
	words := append([]string{name}, args...)
	for i, word := range words {
		words[i] = "'" + strings.ReplaceAll(word, "'", "'\\''") + "'"
	}
	session, err := r.client.NewSession()
	if err != nil {
		return nil, err
	}
	defer session.Close()
	stdout, err := session.StdoutPipe()
	if err != nil {
		return nil, err
	}
	session.Stderr = io.Discard
	if err := session.Start(strings.Join(words, " ")); err != nil {
		return nil, err
	}
	const maxOutput = 1 << 20
	output, err := io.ReadAll(io.LimitReader(stdout, maxOutput+1))
	if err != nil || len(output) > maxOutput {
		_ = session.Close()
		return nil, errors.New("remote quota command output is unavailable or too large")
	}
	if err := session.Wait(); err != nil {
		return nil, fmt.Errorf("remote quota command failed: %w", err)
	}
	return output, ctx.Err()
}

func rejectNestedMounts(mountinfo, root string) error {
	if strings.TrimSpace(mountinfo) == "" {
		return errors.New("remote mount information is empty")
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for _, line := range strings.Split(strings.TrimSpace(mountinfo), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 10 || !strings.Contains(line, " - ") {
			return errors.New("invalid remote mount information")
		}
		if _, err := strconv.ParseUint(fields[0], 10, 64); err != nil {
			return errors.New("invalid remote mount identity")
		}
		mount := unescape.Replace(fields[4])
		if !path.IsAbs(mount) || path.Clean(mount) != mount {
			return errors.New("invalid remote mount path")
		}
		if strings.HasPrefix(mount, root+"/") {
			return errors.New("remote account contains a nested mount")
		}
	}
	return nil
}
