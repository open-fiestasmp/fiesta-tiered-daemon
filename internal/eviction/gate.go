package eviction

import (
	"math"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
)

const (
	PlayerRadiusBlocks = 1000.0
	FreshEvidenceAge   = 5 * time.Second
)

type Candidate struct {
	Key           index.Key
	Pinned        bool
	LastAccessed  time.Time
	BundleBytes   int64
	BundlePaths   []string
	BundleScanAt  time.Time
	BundleScanned bool
	HeaderBytes   int64
	HeaderValid   bool
}

type Position struct {
	X float64
	Z float64
}

type Evidence struct {
	Now                      time.Time
	IdleTTL                  time.Duration
	ProximityBarrierAt       time.Time
	PlayerSnapshotAt         time.Time
	PlayerSnapshotVerified   bool
	ProximityBarrierHeld     bool
	Players                  []Position
	PaperChunkBarrierAt      time.Time
	PaperLoadedSnapshotAt    time.Time
	PaperLoadedSnapshotValid bool
	PaperChunkBarrierHeld    bool
	PaperLoadedRegions       []index.Key
	EvictionGateAt           time.Time
	FDScanAt                 time.Time
	FDScanVerified           bool
	EvictionGateHeld         bool
	OpenFDPaths              []string
	QuotaMeasuredAt          time.Time
	QuotaVerified            bool
	Tier2UsedBytes           int64
	Tier2ReservedBytes       int64
	GitStagingBytes          int64
	Tier2HardLimit           int64
	Tier2HighWater           int64
	ChunkyBarrierAt          time.Time
	ChunkyBarrierHeld        bool
}

type Decision struct {
	Eligible bool
	Reasons  []string
}

// Evaluate trusts its supplied evidence and only reports whether a candidate
// passes the dry-run gates. It does not collect evidence or mutate any state.
func Evaluate(candidate Candidate, evidence Evidence) Decision {
	var reasons []string
	if evidence.Now.IsZero() || evidence.IdleTTL <= 0 || candidate.LastAccessed.IsZero() || candidate.LastAccessed.After(evidence.Now) || evidence.Now.Sub(candidate.LastAccessed) < evidence.IdleTTL {
		reasons = append(reasons, "region is not verified idle beyond the configured TTL")
	}
	if candidate.Pinned {
		reasons = append(reasons, "region is pinned")
	}
	if candidate.Key.Dimension != "overworld" && candidate.Key.Dimension != "nether" && candidate.Key.Dimension != "end" {
		reasons = append(reasons, "region dimension is invalid")
	}
	if candidate.BundleBytes < 8192 || len(candidate.BundlePaths) == 0 {
		reasons = append(reasons, "complete region bundle size or paths are missing")
	} else if !fresh(evidence.Now, candidate.BundleScanAt) || !candidate.BundleScanned || !allAbsolute(candidate.BundlePaths) {
		reasons = append(reasons, "complete region bundle scan is missing, stale, or unverified")
	} else if candidate.BundleScanAt.Before(evidence.FDScanAt) || candidate.BundleScanAt.Before(evidence.EvictionGateAt) || candidate.BundleScanAt.Before(evidence.PaperLoadedSnapshotAt) {
		reasons = append(reasons, "bundle scan predates the held eviction gate or descriptor check")
	}
	if candidate.HeaderBytes < 8192 || !candidate.HeaderValid {
		reasons = append(reasons, "region header has not passed validation")
	}
	if !evidence.ChunkyBarrierHeld || evidence.ChunkyBarrierAt.IsZero() || candidate.BundleScanAt.Before(evidence.ChunkyBarrierAt) {
		reasons = append(reasons, "Chunky writer barrier is not held during the source scan")
	}
	if !fresh(evidence.Now, evidence.PlayerSnapshotAt) || !evidence.PlayerSnapshotVerified {
		reasons = append(reasons, "player proximity snapshot is missing, stale, or unverified")
	} else {
		for _, player := range evidence.Players {
			if !finite(player.X) || !finite(player.Z) {
				reasons = append(reasons, "player proximity snapshot contains invalid coordinates")
				break
			}
			if distanceToRegion(player, candidate.Key) <= PlayerRadiusBlocks {
				reasons = append(reasons, "a player is within 1000 blocks of the region")
				break
			}
		}
	}
	if !evidence.ProximityBarrierHeld || evidence.ProximityBarrierAt.IsZero() || evidence.PlayerSnapshotAt.Before(evidence.ProximityBarrierAt) {
		reasons = append(reasons, "player movement barrier is not held")
	}
	if !fresh(evidence.Now, evidence.PaperLoadedSnapshotAt) || !evidence.PaperLoadedSnapshotValid {
		reasons = append(reasons, "Paper loaded-chunk snapshot is missing, stale, or unverified")
	} else {
		if !validRegionKeys(evidence.PaperLoadedRegions) {
			reasons = append(reasons, "Paper loaded-chunk snapshot contains an invalid region")
		}
		if containsRegion(evidence.PaperLoadedRegions, candidate.Key) {
			reasons = append(reasons, "Paper still has chunks loaded for the region")
		}
	}
	if !evidence.PaperChunkBarrierHeld || evidence.PaperChunkBarrierAt.IsZero() || evidence.PaperLoadedSnapshotAt.Before(evidence.PaperChunkBarrierAt) {
		reasons = append(reasons, "Paper chunk-load barrier is not held")
	}
	if !evidence.ChunkyBarrierHeld || evidence.ChunkyBarrierAt.IsZero() || evidence.FDScanAt.Before(evidence.ChunkyBarrierAt) {
		reasons = append(reasons, "Chunky writer barrier is not held during the descriptor check")
	}
	if !fresh(evidence.Now, evidence.FDScanAt) || !evidence.FDScanVerified {
		reasons = append(reasons, "Paper file-descriptor scan is missing, stale, or unverified")
	} else if !evidence.EvictionGateHeld || evidence.EvictionGateAt.IsZero() || evidence.FDScanAt.Before(evidence.EvictionGateAt) {
		reasons = append(reasons, "FUSE eviction gate is not held during the descriptor check")
	} else if overlapsOpenFile(candidate.BundlePaths, evidence.OpenFDPaths) {
		reasons = append(reasons, "Paper still has a bundle member open")
	}
	if !fresh(evidence.Now, evidence.QuotaMeasuredAt) || !evidence.QuotaVerified {
		reasons = append(reasons, "Tier 2 quota measurement is missing, stale, or unverified")
	} else if evidence.Tier2HardLimit != index.Tier2HardLimit || evidence.Tier2HighWater != index.Tier2HighWater || evidence.Tier2UsedBytes < 0 || evidence.Tier2ReservedBytes < 0 || evidence.GitStagingBytes < 0 {
		reasons = append(reasons, "shared Tier 2 quota does not match the enforced limits or has invalid usage")
	} else {
		usage := []int64{evidence.Tier2UsedBytes, evidence.Tier2ReservedBytes, evidence.GitStagingBytes, candidate.BundleBytes}
		if exceeds(evidence.Tier2HardLimit, usage...) {
			reasons = append(reasons, "Tier 2 hard limit would be exceeded, including Git staging")
		}
		if exceeds(evidence.Tier2HighWater, usage...) {
			reasons = append(reasons, "Tier 2 high-water mark would be exceeded, including Git staging")
		}
	}
	sort.Strings(reasons)
	return Decision{Eligible: len(reasons) == 0, Reasons: reasons}
}

// EvaluateReadyRemoval checks the shorter recovery path after a durable,
// verified remote marker has already been published. It deliberately omits
// quota growth and source-bundle scanning; the caller must independently
// verify the remote object and have the source remover validate every file it
// finds before unlinking it.
func EvaluateReadyRemoval(key index.Key, paths []string, evidence Evidence) Decision {
	var reasons []string
	if key.Dimension != "overworld" && key.Dimension != "nether" && key.Dimension != "end" {
		reasons = append(reasons, "region dimension is invalid")
	}
	if len(paths) == 0 || !allAbsolute(paths) {
		reasons = append(reasons, "ready region paths are missing or invalid")
	}
	if !fresh(evidence.Now, evidence.PlayerSnapshotAt) || !evidence.PlayerSnapshotVerified {
		reasons = append(reasons, "player proximity snapshot is missing, stale, or unverified")
	} else {
		for _, player := range evidence.Players {
			if !finite(player.X) || !finite(player.Z) {
				reasons = append(reasons, "player proximity snapshot contains invalid coordinates")
				break
			}
			if distanceToRegion(player, key) <= PlayerRadiusBlocks {
				reasons = append(reasons, "a player is within 1000 blocks of the region")
				break
			}
		}
	}
	if !evidence.ProximityBarrierHeld || evidence.ProximityBarrierAt.IsZero() || evidence.PlayerSnapshotAt.Before(evidence.ProximityBarrierAt) {
		reasons = append(reasons, "player movement barrier is not held")
	}
	if !fresh(evidence.Now, evidence.PaperLoadedSnapshotAt) || !evidence.PaperLoadedSnapshotValid {
		reasons = append(reasons, "Paper loaded-chunk snapshot is missing, stale, or unverified")
	} else {
		if !validRegionKeys(evidence.PaperLoadedRegions) {
			reasons = append(reasons, "Paper loaded-chunk snapshot contains an invalid region")
		}
		if containsRegion(evidence.PaperLoadedRegions, key) {
			reasons = append(reasons, "Paper still has chunks loaded for the region")
		}
	}
	if !evidence.PaperChunkBarrierHeld || evidence.PaperChunkBarrierAt.IsZero() || evidence.PaperLoadedSnapshotAt.Before(evidence.PaperChunkBarrierAt) {
		reasons = append(reasons, "Paper chunk-load barrier is not held")
	}
	if !evidence.ChunkyBarrierHeld || evidence.ChunkyBarrierAt.IsZero() || evidence.FDScanAt.Before(evidence.ChunkyBarrierAt) {
		reasons = append(reasons, "Chunky writer barrier is not held during the descriptor check")
	}
	if !fresh(evidence.Now, evidence.FDScanAt) || !evidence.FDScanVerified {
		reasons = append(reasons, "Paper file-descriptor scan is missing, stale, or unverified")
	} else if !evidence.EvictionGateHeld || evidence.EvictionGateAt.IsZero() || evidence.FDScanAt.Before(evidence.EvictionGateAt) {
		reasons = append(reasons, "FUSE eviction gate is not held during the descriptor check")
	} else if overlapsOpenFile(paths, evidence.OpenFDPaths) {
		reasons = append(reasons, "Paper still has a bundle member open")
	}
	sort.Strings(reasons)
	return Decision{Eligible: len(reasons) == 0, Reasons: reasons}
}

func fresh(now, observed time.Time) bool {
	return !now.IsZero() && !observed.IsZero() && !observed.After(now) && now.Sub(observed) <= FreshEvidenceAge
}

func finite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func distanceToRegion(player Position, key index.Key) float64 {
	minX := float64(key.RegionX) * 512
	minZ := float64(key.RegionZ) * 512
	maxX := minX + 511
	maxZ := minZ + 511
	dx := math.Max(math.Max(minX-player.X, 0), player.X-maxX)
	dz := math.Max(math.Max(minZ-player.Z, 0), player.Z-maxZ)
	return math.Hypot(dx, dz)
}

func overlapsOpenFile(bundlePaths, openPaths []string) bool {
	bundle := make(map[string]struct{}, len(bundlePaths))
	for _, path := range bundlePaths {
		if filepath.IsAbs(path) {
			bundle[filepath.Clean(path)] = struct{}{}
		}
	}
	for _, path := range openPaths {
		path = strings.TrimSuffix(path, " (deleted)")
		if !filepath.IsAbs(path) {
			continue
		}
		if _, ok := bundle[filepath.Clean(path)]; ok {
			return true
		}
	}
	return false
}

func containsRegion(regions []index.Key, target index.Key) bool {
	for _, region := range regions {
		if region == target {
			return true
		}
	}
	return false
}

func validRegionKeys(regions []index.Key) bool {
	for _, region := range regions {
		if region.Dimension != "overworld" && region.Dimension != "nether" && region.Dimension != "end" {
			return false
		}
	}
	return true
}

func allAbsolute(paths []string) bool {
	seen := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if !filepath.IsAbs(path) {
			return false
		}
		path = filepath.Clean(path)
		if _, ok := seen[path]; ok {
			return false
		}
		seen[path] = struct{}{}
	}
	return true
}

func exceeds(limit int64, values ...int64) bool {
	var total int64
	for _, value := range values {
		if value < 0 || total > limit-value {
			return true
		}
		total += value
	}
	return total > limit
}
