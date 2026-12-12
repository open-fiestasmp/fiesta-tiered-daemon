package quota

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/sftpstore"
)

type accountUsageSource struct {
	usage sftpstore.Usage
	err   error
	root  string
}

func (s *accountUsageSource) MeasureAccountUsage(_ context.Context, root string) (sftpstore.Usage, error) {
	s.root = root
	return s.usage, s.err
}

type tierUsageRecorder struct {
	tier     index.Tier
	used     int64
	external int64
	at       time.Time
	err      error
}

func (r *tierUsageRecorder) ReconcileTierUsage(tier index.Tier, used, external int64, at time.Time) error {
	r.tier, r.used, r.external, r.at = tier, used, external, at
	return r.err
}

func TestRefreshTier2AccountUsageReportsBothTiersOfUsage(t *testing.T) {
	at := time.Now().UTC()
	source := &accountUsageSource{usage: sftpstore.Usage{Tier2LogicalBytes: 120, ExternalLogicalBytes: 340, FreeBytes: 500, MeasuredAt: at}}
	reporter := &tierUsageRecorder{}
	got, err := RefreshTier2AccountUsage(context.Background(), source, reporter, "/home/fiesta")
	if err != nil {
		t.Fatal(err)
	}
	if got.Tier2LogicalBytes != 120 || source.root != "/home/fiesta" || reporter.tier != index.USA || reporter.used != 120 || reporter.external != 340 || !reporter.at.Equal(at) {
		t.Fatalf("usage = %#v, source = %#v, reporter = %#v", got, source, reporter)
	}
}

func TestRefreshTier2AccountUsageRejectsInvalidOrMissingEvidence(t *testing.T) {
	at := time.Now().UTC()
	tests := []struct {
		name    string
		usage   sftpstore.Usage
		err     error
		root    string
		wantErr bool
	}{
		{name: "relative root", root: "home/fiesta", wantErr: true},
		{name: "filesystem root", root: "/", wantErr: true},
		{name: "missing timestamp", root: "/home/fiesta", usage: sftpstore.Usage{Tier2LogicalBytes: 1}, wantErr: true},
		{name: "negative bytes", root: "/home/fiesta", usage: sftpstore.Usage{Tier2LogicalBytes: -1, MeasuredAt: at}, wantErr: true},
		{name: "source failed", root: "/home/fiesta", err: errors.New("measurement failed"), wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := &accountUsageSource{usage: test.usage, err: test.err}
			if _, err := RefreshTier2AccountUsage(context.Background(), source, &tierUsageRecorder{}, test.root); (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

func TestRefreshTier2AccountUsageReturnsQuotaError(t *testing.T) {
	at := time.Now().UTC()
	source := &accountUsageSource{usage: sftpstore.Usage{Tier2LogicalBytes: 1, MeasuredAt: at}}
	reporter := &tierUsageRecorder{err: index.ErrHardLimit}
	got, err := RefreshTier2AccountUsage(context.Background(), source, reporter, "/home/fiesta")
	if !errors.Is(err, index.ErrHardLimit) || got.Tier2LogicalBytes != 1 {
		t.Fatalf("usage = %#v, error = %v", got, err)
	}
}
