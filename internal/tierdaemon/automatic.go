//go:build linux

package tierdaemon

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/chunkylock"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/index"
	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/transfer"
)

// AutomaticConfig enables one bounded, guarded move per interval. A nil
// configuration leaves scheduling disabled.
type AutomaticConfig struct {
	TargetFreeBytes uint64
	IntervalSeconds int64
	RetireRetained  bool
}

func (c AutomaticConfig) validate(reserve uint64) error {
	if c.TargetFreeBytes < reserve || c.IntervalSeconds < 300 || c.IntervalSeconds > 86400 {
		return errors.New("automatic target must cover the local reserve and interval must be 300–86400 seconds")
	}
	return nil
}

type AutomaticEvent struct {
	State string
	Key   index.Key
	Bytes int64
	Error error
}

// RunAutomatic runs until cancellation or an uncertain transfer result.
// A failed move after staging may require offline recovery, so it is never
// retried automatically. Every move goes through the same guards as Pilot.
func (r *Runtime) RunAutomatic(ctx context.Context, report func(AutomaticEvent)) error {
	if r == nil || r.cfg.Automatic == nil || !r.cfg.AllowPilot || r.done == nil {
		return errors.New("automatic transfers are disabled")
	}
	if !r.automatic.TryLock() {
		return errors.New("automatic scheduler is already running")
	}
	defer r.automatic.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-r.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	config := *r.cfg.Automatic
	if err := config.validate(r.cfg.MinFreeBytes); err != nil {
		return err
	}
	var cursor discoveryCursor
	plan := func(ctx context.Context, target uint64) (Plan, error) {
		p, err := r.Plan(ctx, target)
		if err != nil || p.LocalFreeBytes >= target || !p.RemoteMeasured {
			return p, err
		}
		if needsRemoteSpace(p) && len(p.Candidates) == 0 && config.RetireRetained && r.cfg.AllowRetirement {
			available, err := r.hasRetirementCandidate()
			if err != nil || available {
				return p, err
			}
		}
		if !shouldDiscover(p, target) {
			return p, nil
		}
		// Newly indexed regions start their idle timer now and cannot appear
		// in this pass's candidates. Avoid taking writer barriers while idle.
		err = discoverBatch(ctx, func(ctx context.Context) (index.Key, error) {
			return r.discoverNext(ctx, &cursor)
		}, report)
		if err != nil {
			return Plan{}, err
		}
		return p, nil
	}
	var retire func(context.Context, index.Key) (index.Key, int64, error)
	if config.RetireRetained && r.cfg.AllowRetirement {
		retire = r.retireNext
	}
	return runAutomatic(ctx, config, plan, r.Pilot, retire, report)
}

func needsRemoteSpace(p Plan) bool {
	return p.MoveBlockedByHeadroom || p.RemoteHeadroomBytes < 8192
}

func shouldDiscover(p Plan, target uint64) bool {
	return p.LocalFreeBytes < target && p.RemoteMeasured && len(p.Candidates) == 0 && p.RemoteHeadroomBytes >= 8192
}

func runAutomatic(ctx context.Context, config AutomaticConfig,
	plan func(context.Context, uint64) (Plan, error),
	move func(context.Context, index.Key) (transfer.Result, error),
	retire func(context.Context, index.Key) (index.Key, int64, error), report func(AutomaticEvent)) error {
	var last, lastRetired index.Key
	for {
		if ctx.Err() != nil {
			return nil
		}
		event, err := automaticCycle(ctx, config.TargetFreeBytes, plan, move, retire, last, lastRetired)
		if event.State == "retired" || event.State == "retirement-deferred" {
			lastRetired = event.Key
		} else if event.Key.Dimension != "" {
			last = event.Key
		}
		if report != nil {
			report(event)
		}
		if err != nil {
			return err
		}
		timer := time.NewTimer(time.Duration(config.IntervalSeconds) * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

// A full remote allocation can be relieved by retiring one verified duplicate.
// Each pass considers a single candidate and rechecks it through Retire.
func automaticCycle(ctx context.Context, target uint64,
	plan func(context.Context, uint64) (Plan, error),
	move func(context.Context, index.Key) (transfer.Result, error),
	retire func(context.Context, index.Key) (index.Key, int64, error), last, lastRetired index.Key) (AutomaticEvent, error) {
	p, err := plan(ctx, target)
	if err == nil && retire != nil && p.LocalFreeBytes < target && p.RemoteMeasured &&
		needsRemoteSpace(p) && len(p.Candidates) == 0 {
		key, bytes, retireErr := retire(ctx, lastRetired)
		switch {
		case errors.Is(retireErr, errNoRetirementCandidate):
			return AutomaticEvent{State: "remote-full"}, nil
		case errors.Is(retireErr, transfer.ErrRetirementDeferred), errors.Is(retireErr, chunkylock.ErrBusy),
			errors.Is(retireErr, transfer.ErrPaperBusy), errors.Is(retireErr, transfer.ErrPaperUnavailable):
			return AutomaticEvent{State: "retirement-deferred", Key: key, Error: retireErr}, nil
		case retireErr != nil:
			return AutomaticEvent{State: "stopped", Key: key, Error: retireErr}, fmt.Errorf("automatic retirement requires review: %w", retireErr)
		case bytes < 8192 || bytes > PilotMaxBytes || key.Dimension == "":
			return AutomaticEvent{State: "stopped", Key: key}, errors.New("unexpected automatic retirement result")
		default:
			return AutomaticEvent{State: "retired", Key: key, Bytes: bytes}, nil
		}
	}
	return automaticStep(ctx, target, func(context.Context, uint64) (Plan, error) { return p, err }, move, last)
}

func automaticStep(ctx context.Context, target uint64,
	plan func(context.Context, uint64) (Plan, error),
	move func(context.Context, index.Key) (transfer.Result, error), last index.Key) (AutomaticEvent, error) {
	p, err := plan(ctx, target)
	if errors.Is(err, errDiscoveryGuard) {
		return AutomaticEvent{State: "stopped", Error: err}, fmt.Errorf("discovery requires review: %w", err)
	}
	if err != nil {
		return AutomaticEvent{State: "deferred", Error: fmt.Errorf("plan: %w", err)}, nil
	}
	if p.LocalFreeBytes >= target || !p.RemoteMeasured || len(p.Candidates) == 0 {
		return AutomaticEvent{State: "idle"}, nil
	}
	// A busy region must not starve other candidates on subsequent passes.
	position := 0
	for i, candidate := range p.Candidates {
		if candidate.Key == last {
			position = (i + 1) % len(p.Candidates)
			break
		}
	}
	candidate := p.Candidates[position]
	if candidate.Bytes <= 0 || candidate.Bytes > PilotMaxBytes {
		return AutomaticEvent{State: "stopped"}, errors.New("invalid automatic candidate")
	}
	result, err := move(ctx, candidate.Key)
	if errors.Is(err, ErrPilotDeferred) {
		return AutomaticEvent{State: "deferred", Key: candidate.Key, Error: err}, nil
	}
	if err != nil {
		return AutomaticEvent{State: "stopped", Key: candidate.Key, Error: err}, fmt.Errorf("automatic move requires review: %w", err)
	}
	if result.State != index.Warm || result.StoredBytes <= 0 || result.StoredBytes > PilotMaxBytes {
		return AutomaticEvent{State: "stopped", Key: candidate.Key}, errors.New("unexpected automatic move result")
	}
	return AutomaticEvent{State: "moved", Key: candidate.Key, Bytes: result.StoredBytes}, nil
}
