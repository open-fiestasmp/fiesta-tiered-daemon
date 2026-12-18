package osquota

import (
	"errors"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"time"
)

// Proof contains quota evidence accepted by the eviction gate. Its fields are
// private so callers must obtain it by parsing the command output they just
// collected.
type Proof struct {
	path          string
	limitBytes    int64
	usedBytes     int64
	externalBytes int64
	measuredAt    time.Time
	authority     string
	tierRoot      string
}

// Subvolume identifies the Btrfs subvolume containing a configured path.
type Subvolume struct {
	path string
	id   uint64
}

func (p Proof) LimitBytes() int64     { return p.limitBytes }
func (p Proof) UsedBytes() int64      { return p.usedBytes }
func (p Proof) ExternalBytes() int64  { return p.externalBytes }
func (p Proof) MeasuredAt() time.Time { return p.measuredAt }
func (p Proof) Path() string          { return p.path }
func (p Proof) Authority() string     { return p.authority }
func (p Proof) TierRoot() string      { return p.tierRoot }

// ParseBtrfsSubvolume checks matching output from `btrfs inspect-internal
// rootid`, `btrfs subvolume show`, and `stat -c %i` for path. The path must be
// the subvolume root itself, not merely a directory inside its parent.
func ParseBtrfsSubvolume(subvolumePath, rootIDOutput, showOutput, inodeOutput string) (Subvolume, error) {
	if !path.IsAbs(subvolumePath) || path.Clean(subvolumePath) != subvolumePath {
		return Subvolume{}, errors.New("clean absolute Btrfs subvolume path is required")
	}
	rootID, err := strconv.ParseUint(strings.TrimSpace(rootIDOutput), 10, 64)
	if err != nil || rootID == 0 {
		return Subvolume{}, errors.New("Btrfs rootid output is invalid")
	}
	var showID uint64
	found := false
	for _, line := range strings.Split(showOutput, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok || strings.TrimSpace(key) != "Subvolume ID" {
			continue
		}
		if found {
			return Subvolume{}, errors.New("Btrfs subvolume output contains duplicate IDs")
		}
		showID, err = strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err != nil || showID == 0 {
			return Subvolume{}, errors.New("Btrfs subvolume ID is invalid")
		}
		found = true
	}
	if !found || rootID != showID {
		return Subvolume{}, errors.New("Btrfs path is not the expected isolated subvolume")
	}
	inode, err := strconv.ParseUint(strings.TrimSpace(inodeOutput), 10, 64)
	if err != nil || inode != 256 {
		return Subvolume{}, errors.New("Btrfs path is not a subvolume root")
	}
	return Subvolume{path: subvolumePath, id: showID}, nil
}

// ParseBtrfsSimpleQuota accepts `btrfs quota status` output and
// `btrfs qgroup show --raw -r -e` output for the expected level-0 subvolume
// qgroup. The caller remains responsible for collecting all outputs from the
// mounted filesystem and checking that it is the filesystem configured for Tier 2.
func ParseBtrfsSimpleQuota(statusOutput, qgroupOutput string, subvolume Subvolume, expectedLimit int64, measuredAt time.Time) (Proof, error) {
	if subvolume.id == 0 || subvolume.path == "" || expectedLimit <= 0 || measuredAt.IsZero() {
		return Proof{}, errors.New("Btrfs subvolume, positive quota limit, and measurement time are required")
	}
	status, err := parseStatus(statusOutput, subvolume.path)
	if err != nil {
		return Proof{}, err
	}
	if status["Enabled"] != "yes" || (status["Mode"] != "squota" && status["Mode"] != "squota (simplified accounting)") || status["Inconsistent"] != "no" || status["Override limits"] != "no" {
		return Proof{}, errors.New("Btrfs simple quotas are disabled, inconsistent, overridden, or not active")
	}

	wanted := fmt.Sprintf("0/%d", subvolume.id)
	var proof Proof
	found := false
	for _, line := range strings.Split(qgroupOutput, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.EqualFold(fields[0], "qgroupid") || isTableSeparator(fields) {
			continue
		}
		id, ok := parseQgroupID(fields[0])
		if !ok {
			return Proof{}, errors.New("Btrfs qgroup output contains an invalid row")
		}
		if id != wanted {
			continue
		}
		if found {
			return Proof{}, errors.New("Btrfs qgroup output contains a duplicate target subvolume")
		}
		if len(fields) < 5 {
			return Proof{}, errors.New("Btrfs qgroup row is incomplete")
		}
		used, err := parseBytes(fields[1])
		if err != nil {
			return Proof{}, errors.New("Btrfs qgroup referenced usage is invalid")
		}
		if _, err := parseBytes(fields[2]); err != nil {
			return Proof{}, errors.New("Btrfs qgroup exclusive usage is invalid")
		}
		limit, err := parseBytes(fields[3])
		if err != nil || limit != uint64(expectedLimit) {
			return Proof{}, errors.New("Btrfs qgroup referenced limit does not match the configured hard cap")
		}
		if fields[4] != "none" {
			if _, err := parseBytes(fields[4]); err != nil {
				return Proof{}, errors.New("Btrfs qgroup exclusive limit is invalid")
			}
			return Proof{}, errors.New("Btrfs qgroup has an unexpected exclusive limit")
		}
		if used > math.MaxInt64 {
			return Proof{}, errors.New("Btrfs qgroup usage exceeds supported range")
		}
		proof = Proof{path: subvolume.path, limitBytes: expectedLimit, usedBytes: int64(used), measuredAt: measuredAt}
		found = true
	}
	if !found {
		return Proof{}, errors.New("Btrfs qgroup for the expected subvolume is missing")
	}
	return proof, nil
}

func isTableSeparator(fields []string) bool {
	for _, field := range fields {
		if strings.Trim(field, "-") != "" {
			return false
		}
	}
	return true
}

func parseStatus(output, expectedPath string) (map[string]string, error) {
	values := make(map[string]string)
	header := "Quotas on " + expectedPath + ":"
	headerFound := false
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if !headerFound {
			if line != header {
				return nil, errors.New("Btrfs quota status path does not match the configured subvolume")
			}
			headerFound = true
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		if _, exists := values[key]; exists {
			return nil, errors.New("Btrfs quota status contains duplicate fields")
		}
		values[key] = value
	}
	if !headerFound {
		return nil, errors.New("Btrfs quota status path is missing")
	}
	for _, key := range []string{"Enabled", "Mode", "Inconsistent", "Override limits"} {
		if values[key] == "" {
			return nil, fmt.Errorf("Btrfs quota status is missing %q", key)
		}
	}
	return values, nil
}

func parseQgroupID(value string) (string, bool) {
	parts := strings.Split(value, "/")
	if len(parts) == 1 {
		if _, err := strconv.ParseUint(parts[0], 10, 64); err != nil {
			return "", false
		}
		return "0/" + parts[0], true
	}
	if len(parts) != 2 {
		return "", false
	}
	level, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return "", false
	}
	id, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return "", false
	}
	return fmt.Sprintf("%d/%d", level, id), true
}

func parseBytes(value string) (uint64, error) {
	if value == "none" {
		return 0, errors.New("unlimited value")
	}
	return strconv.ParseUint(value, 10, 64)
}
