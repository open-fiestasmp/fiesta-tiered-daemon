package eviction

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/testutil"
)

func TestEvaluateCountsOtherAccountFilesAgainstOSLimit(t *testing.T) {
	candidate, evidence := validInputs()
	const root = "/srv/fiesta-volume/mount/regions"
	config := testutil.SSHServer(t, root, func(string) (string, uint32) {
		return `{"capacity":29800000000,"free":28000000000,"image_allocated":1000000000,"external_allocated":28000000000}`, 0
	})
	config.QuotaVolumeImage = "/srv/fiesta-volume/volume.ext4"
	config.QuotaDriverSHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	proof, err := osquota.CollectRemoteQuota(context.Background(), config, root, index.Tier2HardLimit)
	if err != nil {
		t.Fatal(err)
	}
	evidence.OSQuota, evidence.OSQuotaPath = proof, root
	evidence.Now = time.Now()
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "combined Tier 2 storage budget would be exceeded") {
		t.Fatalf("accepted a bundle exceeding the combined account limit: %+v", decision)
	}
}

const quotaStatusFixture = "Quotas on /srv/fiesta:\n  Enabled: yes\n  Mode: squota\n  Inconsistent: no\n  Override limits: no\n"

func quotaProof(at time.Time, used string) osquota.Proof {
	return quotaProofWithLimit(at, used, index.Tier2HardLimit)
}

func quotaProofWithLimit(at time.Time, used string, limit int64) osquota.Proof {
	output := fmt.Sprintf("qgroupid rfer excl max_rfer max_excl path\n0/256 %s %s %d none /srv/fiesta\n", used, used, limit)
	subvolume, err := osquota.ParseBtrfsSubvolume("/srv/fiesta", "256", "Subvolume ID: 256\n", "256")
	if err != nil {
		panic(err)
	}
	proof, err := osquota.ParseBtrfsSimpleQuota(quotaStatusFixture, output, subvolume, limit, at)
	if err != nil {
		panic(err)
	}
	return proof
}

func TestEvaluateRequiresExplicitMatchingLargerQuota(t *testing.T) {
	candidate, evidence := validInputs()
	limits, _ := index.Tier2LimitsFor(80_000_000_000)
	evidence.Tier2HardLimit, evidence.Tier2HighWater = limits.Hard, limits.High
	evidence.OSQuota = quotaProofWithLimit(evidence.Now.Add(-time.Second), "20000000000", limits.Hard)
	if Evaluate(candidate, evidence).Eligible {
		t.Fatal("accepted a larger quota without explicit configuration")
	}
	evidence.ConfiguredTier2Limit = limits.Hard
	if decision := Evaluate(candidate, evidence); !decision.Eligible {
		t.Fatalf("matching quota denied: %+v", decision)
	}
	evidence.OSQuota = quotaProof(evidence.Now.Add(-time.Second), "20000000000")
	if Evaluate(candidate, evidence).Eligible {
		t.Fatal("accepted an OS quota for the wrong limit")
	}
	evidence.ConfiguredTier2Limit = 79_000_000_000
	if Evaluate(candidate, evidence).Eligible {
		t.Fatal("accepted an invalid configured quota")
	}
}

func validInputs() (Candidate, Evidence) {
	now := time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	candidate := Candidate{
		Key:           index.Key{Dimension: "overworld", RegionX: 0, RegionZ: 0},
		LastAccessed:  now.Add(-5 * time.Hour),
		BundleBytes:   1_000_000_000,
		BundlePaths:   []string{"/srv/world/region/r.0.0.mca", "/srv/world/entities/r.0.0.mca", "/srv/world/poi/r.0.0.mca"},
		BundleScanAt:  now.Add(-time.Second),
		BundleScanned: true,
		HeaderBytes:   8192,
		HeaderValid:   true,
	}
	evidence := Evidence{
		Now:                    now,
		IdleTTL:                4 * time.Hour,
		AccessSnapshotAt:       now.Add(-time.Second),
		AccessVerified:         true,
		TrackingStartedAt:      now.Add(-6 * time.Hour),
		RegionAccessAt:         now.Add(-5 * time.Hour),
		ProximityBarrierAt:     now.Add(-3 * time.Second),
		PlayerSnapshotAt:       now.Add(-2 * time.Second),
		PlayerSnapshotVerified: true,
		ProximityBarrierHeld:   true,
		Players:                []Position{{X: 100_000, Z: 100_000}},
		EvictionGateAt:         now.Add(-3 * time.Second),
		FDScanAt:               now.Add(-2 * time.Second),
		FDScanVerified:         true,
		EvictionGateHeld:       true,
		QuotaMeasuredAt:        now.Add(-time.Second),
		QuotaVerified:          true,
		Tier2UsedBytes:         20_000_000_000,
		ExternalBytes:          7_000_000_000,
		Tier2HardLimit:         index.Tier2HardLimit,
		Tier2HighWater:         index.Tier2HighWater,
		OSQuota:                quotaProof(now.Add(-time.Second), "20000000000"),
		OSQuotaPath:            "/srv/fiesta",
		ChunkyBarrierAt:        now.Add(-3 * time.Second),
		ChunkyBarrierHeld:      true,
	}
	return candidate, evidence
}

func TestEvaluateAllowsCandidateExactlyAtHighWater(t *testing.T) {
	candidate, evidence := validInputs()
	decision := Evaluate(candidate, evidence)
	if !decision.Eligible || len(decision.Reasons) != 0 {
		t.Fatalf("decision = %#v, want eligible at exact high-water usage", decision)
	}
}

func TestEvictionRequiresRecentHealthyPaperAccessHistory(t *testing.T) {
	candidate, valid := validInputs()
	for _, tc := range []struct {
		name string
		edit func(*Evidence)
	}{
		{"unverified", func(e *Evidence) { e.AccessVerified = false }},
		{"stale", func(e *Evidence) { e.AccessSnapshotAt = e.Now.Add(-FreshEvidenceAge - time.Second) }},
		{"unknown start", func(e *Evidence) { e.TrackingStartedAt = time.Time{} }},
		{"recent restart", func(e *Evidence) { e.TrackingStartedAt = e.Now.Add(-time.Hour) }},
		{"recent cached access", func(e *Evidence) { e.RegionAccessAt = e.Now.Add(-time.Minute) }},
		{"future access", func(e *Evidence) { e.RegionAccessAt = e.Now.Add(time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence := valid
			tc.edit(&evidence)
			for _, decision := range []Decision{
				Evaluate(candidate, evidence),
				EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, candidate.LastAccessed, evidence),
			} {
				if decision.Eligible || !containsReason(decision, "region is not verified idle beyond the configured TTL") {
					t.Fatalf("unsafe access history accepted: %#v", decision)
				}
			}
		})
	}
}

func TestEvaluateRequiresFreshVerifiedOSQuota(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.OSQuota = osquota.Proof{}
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota measurement is missing, stale, or unverified") {
		t.Fatalf("decision = %#v, want unverified OS quota block", decision)
	}

	evidence.OSQuota = quotaProof(evidence.Now.Add(-FreshEvidenceAge-time.Nanosecond), "20000000000")
	decision = Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota measurement is missing, stale, or unverified") {
		t.Fatalf("decision = %#v, want stale OS quota block", decision)
	}
}

func TestEvaluateRequiresMatchingOSQuotaAndAvailableCapacity(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.OSQuota = osquota.Proof{}
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota measurement is missing, stale, or unverified") {
		t.Fatalf("decision = %#v, want missing OS quota block", decision)
	}

	evidence.OSQuota = quotaProof(evidence.Now.Add(-time.Second), "20000000000")
	evidence.OSQuotaPath = "/srv/other"
	decision = Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota does not match the configured subvolume path") {
		t.Fatalf("decision = %#v, want mismatched OS quota path block", decision)
	}

	evidence.OSQuotaPath = "/srv/fiesta"
	evidence.OSQuota = quotaProof(evidence.Now.Add(-time.Second), "29000000001")
	decision = Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota would be exceeded") {
		t.Fatalf("decision = %#v, want OS quota capacity block", decision)
	}
}

func TestEvaluateReadyRemovalRequiresFreshBarriersAndClearDescriptors(t *testing.T) {
	candidate, evidence := validInputs()
	decision := EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, candidate.LastAccessed, evidence)
	if !decision.Eligible {
		t.Fatalf("ready removal = %#v, want eligible", decision)
	}
	evidence.OpenFDPaths = []string{candidate.BundlePaths[0]}
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, candidate.LastAccessed, evidence)
	if decision.Eligible || !containsReason(decision, "Paper still has a bundle member open") {
		t.Fatalf("ready removal with open handle = %#v", decision)
	}
	evidence.OpenFDPaths = nil
	evidence.Players = []Position{{X: 0, Z: 0}}
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, candidate.LastAccessed, evidence)
	if decision.Eligible || !containsReason(decision, "a player is within 1000 blocks of the region") {
		t.Fatalf("ready removal with nearby player = %#v", decision)
	}
	evidence.Players = []Position{{X: 100_000, Z: 100_000}}
	evidence.ChunkyBarrierHeld = false
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, candidate.LastAccessed, evidence)
	if decision.Eligible || !containsReason(decision, "Chunky writer barrier is not held") {
		t.Fatalf("ready removal without Chunky barrier = %#v", decision)
	}
}

func TestEvaluateBlocksPlayerAtRegionBoundaryRadius(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.Players = []Position{{X: 1511, Z: 200}}
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "a player is within 1000 blocks of the region") {
		t.Fatalf("decision = %#v, want proximity block at exactly 1000 blocks", decision)
	}
}

func TestEvaluateBlocksOpenBundleDescriptorIncludingDeletedPath(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.OpenFDPaths = []string{"/srv/world/entities/r.0.0.mca (deleted)"}
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "Paper still has a bundle member open") {
		t.Fatalf("decision = %#v, want open-file block", decision)
	}
}

func TestEvaluateCountsGitStagingInTier2HighWater(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.ExternalBytes++
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "Tier 2 high-water mark would be exceeded, including external files") {
		t.Fatalf("decision = %#v, want high-water block", decision)
	}
}

func TestEvaluateBlocksStaleOrUnknownEvidence(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.PlayerSnapshotVerified = false
	evidence.FDScanAt = time.Time{}
	evidence.QuotaVerified = false
	evidence.ProximityBarrierHeld = false
	evidence.EvictionGateHeld = false
	evidence.ChunkyBarrierHeld = false
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "player proximity snapshot is missing, stale, or unverified") ||
		!containsReason(decision, "Paper file-descriptor scan is missing, stale, or unverified") ||
		!containsReason(decision, "Tier 2 quota measurement is missing, stale, or unverified") ||
		!containsReason(decision, "Chunky writer barrier is not held") {
		t.Fatalf("decision = %#v, want fail-closed evidence blocks", decision)
	}
}

func TestEvaluateRequiresSnapshotsAfterTheirBarriers(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.ProximityBarrierAt = evidence.PlayerSnapshotAt.Add(time.Second)
	evidence.EvictionGateAt = evidence.FDScanAt.Add(time.Second)
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "player movement barrier is not held") ||
		!containsReason(decision, "FUSE eviction gate is not held during the descriptor check") {
		t.Fatalf("decision = %#v, want snapshot-ordering blocks", decision)
	}
}

func TestEvaluateRequiresBundleScanAfterDescriptorGate(t *testing.T) {
	candidate, evidence := validInputs()
	candidate.BundleScanAt = evidence.FDScanAt.Add(-time.Second)
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "bundle scan predates the held eviction gate or descriptor check") {
		t.Fatalf("decision = %#v, want bundle ordering block", decision)
	}
}

func TestEvaluateBlocksUnverifiedBundleOrHeader(t *testing.T) {
	candidate, evidence := validInputs()
	candidate.BundleScanned = false
	candidate.HeaderValid = false
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "complete region bundle scan is missing, stale, or unverified") ||
		!containsReason(decision, "region header has not passed validation") {
		t.Fatalf("decision = %#v, want bundle and header blocks", decision)
	}
}

func TestEvaluateRejectsRelativeBundlePath(t *testing.T) {
	candidate, evidence := validInputs()
	candidate.BundlePaths[0] = "region/r.0.0.mca"
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "complete region bundle scan is missing, stale, or unverified") {
		t.Fatalf("decision = %#v, want invalid bundle path block", decision)
	}
}

func TestEvaluateBlocksUnexpectedTier2Limit(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.Tier2HardLimit--
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "shared Tier 2 quota does not match the enforced limits or has invalid usage") {
		t.Fatalf("decision = %#v, want exact quota configuration block", decision)
	}
}

func TestEvaluateDoesNotOverflowQuotaSum(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.Tier2UsedBytes = int64(^uint64(0) >> 1)
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "Tier 2 hard limit would be exceeded, including external files") {
		t.Fatalf("decision = %#v, want hard-limit block", decision)
	}
}

func containsReason(decision Decision, want string) bool {
	for _, reason := range decision.Reasons {
		if strings.Contains(reason, want) {
			return true
		}
	}
	return false
}
