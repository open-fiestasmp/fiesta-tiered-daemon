package osquota

import (
	"strings"
	"testing"
	"time"
)

const validSubvolume = `/srv/fiesta
  Name: fiesta
  UUID: 11111111-1111-1111-1111-111111111111
  Subvolume ID: 256
  Generation: 1
`

const validStatus = `Quotas on /srv/fiesta:
  Enabled: yes
  Mode: squota
  Inconsistent: no
  Override limits: no
  Total count: 1
`

const validQgroups = `qgroupid rfer excl max_rfer max_excl
0/256 42000000000 42000000000 80000000000 none /srv/fiesta
`

func TestParseBtrfsSimpleQuota(t *testing.T) {
	at := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	subvolume, err := ParseBtrfsSubvolume("/srv/fiesta", "256\n", validSubvolume, "256\n")
	if err != nil {
		t.Fatal(err)
	}
	proof, err := ParseBtrfsSimpleQuota(validStatus, validQgroups, subvolume, 80_000_000_000, at)
	if err != nil {
		t.Fatal(err)
	}
	if proof.LimitBytes() != 80_000_000_000 || proof.UsedBytes() != 42_000_000_000 || !proof.MeasuredAt().Equal(at) {
		t.Fatalf("proof = %#v", proof)
	}
}

func TestParseBtrfsSimpleQuotaRealOutput(t *testing.T) {
	subvolume, err := ParseBtrfsSubvolume("/srv/fiesta", "256\n", validSubvolume, "256\n")
	if err != nil {
		t.Fatal(err)
	}
	status := strings.Replace(validStatus, "Mode: squota", "Mode: squota (simplified accounting)", 1)
	groups := "Qgroupid    Referenced    Exclusive  Max referenced  Max exclusive   Path \n" +
		"--------    ----------    ---------  --------------  -------------   ---- \n" +
		"0/5              16384        16384            none           none   <toplevel>\n" +
		"0/256            16384        16384     80000000000           none   fiesta\n"
	proof, err := ParseBtrfsSimpleQuota(status, groups, subvolume, 80_000_000_000, time.Now())
	if err != nil || proof.UsedBytes() != 16384 {
		t.Fatalf("proof = %#v, err = %v", proof, err)
	}
}

func TestParseBtrfsSimpleQuotaFailsClosed(t *testing.T) {
	tests := []struct {
		name   string
		status string
		groups string
		id     uint64
		limit  int64
	}{
		{name: "disabled", status: strings.Replace(validStatus, "Enabled: yes", "Enabled: no", 1), groups: validQgroups, id: 256, limit: 80_000_000_000},
		{name: "wrong status path", status: strings.Replace(validStatus, "/srv/fiesta", "/srv/other", 1), groups: validQgroups, id: 256, limit: 80_000_000_000},
		{name: "full qgroups", status: strings.Replace(validStatus, "Mode: squota", "Mode: qgroup (full accounting)", 1), groups: validQgroups, id: 256, limit: 80_000_000_000},
		{name: "inconsistent", status: strings.Replace(validStatus, "Inconsistent: no", "Inconsistent: yes", 1), groups: validQgroups, id: 256, limit: 80_000_000_000},
		{name: "overridden", status: strings.Replace(validStatus, "Override limits: no", "Override limits: yes", 1), groups: validQgroups, id: 256, limit: 80_000_000_000},
		{name: "missing qgroup", status: validStatus, groups: "qgroupid rfer excl max_rfer max_excl path\n0/257 1 1 80000000000 none /srv/fiesta\n", id: 256, limit: 80_000_000_000},
		{name: "mismatched limit", status: validStatus, groups: strings.Replace(validQgroups, "80000000000", "80000000001", 1), id: 256, limit: 80_000_000_000},
		{name: "exclusive limit", status: validStatus, groups: strings.Replace(validQgroups, "none /srv", "70000000000 /srv", 1), id: 256, limit: 80_000_000_000},
		{name: "duplicate target", status: validStatus, groups: validQgroups + "0/256 1 1 80000000000 none /srv/fiesta\n", id: 256, limit: 80_000_000_000},
		{name: "malformed row", status: validStatus, groups: validQgroups + "quota unavailable\n", id: 256, limit: 80_000_000_000},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if proof, err := ParseBtrfsSimpleQuota(test.status, test.groups, Subvolume{path: "/srv/fiesta", id: test.id}, test.limit, time.Now()); err == nil || proof != (Proof{}) {
				t.Fatalf("proof = %#v, err = %v; want an empty proof and error", proof, err)
			}
		})
	}
}

func TestParseBtrfsSimpleQuotaRequiresCompleteInput(t *testing.T) {
	at := time.Now()
	for _, test := range []struct {
		id    uint64
		limit int64
		at    time.Time
	}{
		{id: 0, limit: 80_000_000_000, at: at},
		{id: 256, limit: 0, at: at},
		{id: 256, limit: 80_000_000_000},
	} {
		if proof, err := ParseBtrfsSimpleQuota(validStatus, validQgroups, Subvolume{path: "/srv/fiesta", id: test.id}, test.limit, test.at); err == nil || proof != (Proof{}) {
			t.Fatalf("proof = %#v, err = %v; want an empty proof and error", proof, err)
		}
	}
	if subvolume, err := ParseBtrfsSubvolume("srv/fiesta", "256", validSubvolume, "256"); err == nil || subvolume != (Subvolume{}) {
		t.Fatalf("subvolume = %#v, err = %v; want an empty subvolume for relative path", subvolume, err)
	}
	if subvolume, err := ParseBtrfsSubvolume("/srv/fiesta", "not-an-id", validSubvolume, "256"); err == nil || subvolume != (Subvolume{}) {
		t.Fatalf("subvolume = %#v, err = %v; want an empty subvolume for invalid rootid", subvolume, err)
	}
	if subvolume, err := ParseBtrfsSubvolume("/home/fiesta", "5", "Subvolume ID: 5\n", "131072"); err == nil || subvolume != (Subvolume{}) {
		t.Fatalf("subvolume = %#v, err = %v; want an empty subvolume for mismatched path identity", subvolume, err)
	}
	if subvolume, err := ParseBtrfsSubvolume("/srv/fiesta", "256", validSubvolume, "131072"); err == nil || subvolume != (Subvolume{}) {
		t.Fatalf("subvolume = %#v, err = %v; want an empty subvolume for a non-root directory", subvolume, err)
	}
}
