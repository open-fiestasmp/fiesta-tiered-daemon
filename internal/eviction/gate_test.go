package eviction

import (
	"strings"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/osquota"
)

const quotaStatusFixture = "Quotas on /srv/fiesta:\n  Enabled: yes\n  Mode: squota\n  Inconsistent: no\n  Override limits: no\n"

func quotaProof(at time.Time, used string) osquota.Proof {
	output := "qgroupid rfer excl max_rfer max_excl path\n0/256 " + used + " " + used + " 80000000000 none /srv/fiesta\n"
	subvolume, err := osquota.ParseBtrfsSubvolume("/srv/fiesta", "256", "Subvolume ID: 256\n", "256")
	if err != nil {
		panic(err)
	}
	proof, err := osquota.ParseBtrfsSimpleQuota(quotaStatusFixture, output, subvolume, index.Tier2HardLimit, at)
	if err != nil {
		panic(err)
	}
	return proof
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
		Tier2UsedBytes:         50_000_000_000,
		GitStagingBytes:        24_000_000_000,
		Tier2HardLimit:         index.Tier2HardLimit,
		Tier2HighWater:         index.Tier2HighWater,
		OSQuota:                quotaProof(now.Add(-time.Second), "50000000000"),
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

func TestEvaluateRequiresFreshVerifiedOSQuota(t *testing.T) {
	candidate, evidence := validInputs()
	evidence.OSQuota = osquota.Proof{}
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota measurement is missing, stale, or unverified") {
		t.Fatalf("decision = %#v, want unverified OS quota block", decision)
	}

	evidence.OSQuota = quotaProof(evidence.Now.Add(-FreshEvidenceAge-time.Nanosecond), "50000000000")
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

	evidence.OSQuota = quotaProof(evidence.Now.Add(-time.Second), "50000000000")
	evidence.OSQuotaPath = "/srv/other"
	decision = Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota does not match the configured subvolume path") {
		t.Fatalf("decision = %#v, want mismatched OS quota path block", decision)
	}

	evidence.OSQuotaPath = "/srv/fiesta"
	evidence.OSQuota = quotaProof(evidence.Now.Add(-time.Second), "79000000001")
	decision = Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "OS-enforced Tier 2 quota would be exceeded") {
		t.Fatalf("decision = %#v, want OS quota capacity block", decision)
	}
}

func TestEvaluateReadyRemovalRequiresFreshBarriersAndClearDescriptors(t *testing.T) {
	candidate, evidence := validInputs()
	decision := EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, evidence)
	if !decision.Eligible {
		t.Fatalf("ready removal = %#v, want eligible", decision)
	}
	evidence.OpenFDPaths = []string{candidate.BundlePaths[0]}
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, evidence)
	if decision.Eligible || !containsReason(decision, "Paper still has a bundle member open") {
		t.Fatalf("ready removal with open handle = %#v", decision)
	}
	evidence.OpenFDPaths = nil
	evidence.Players = []Position{{X: 0, Z: 0}}
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, evidence)
	if decision.Eligible || !containsReason(decision, "a player is within 1000 blocks of the region") {
		t.Fatalf("ready removal with nearby player = %#v", decision)
	}
	evidence.Players = []Position{{X: 100_000, Z: 100_000}}
	evidence.ChunkyBarrierHeld = false
	decision = EvaluateReadyRemoval(candidate.Key, candidate.BundlePaths, evidence)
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
	evidence.GitStagingBytes++
	decision := Evaluate(candidate, evidence)
	if decision.Eligible || !containsReason(decision, "Tier 2 high-water mark would be exceeded, including Git staging") {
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
	if decision.Eligible || !containsReason(decision, "Tier 2 hard limit would be exceeded, including Git staging") {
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
