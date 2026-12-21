package startup

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/open-fiestasmp/fiesta-tiered-daemon/internal/regionfs"
)

type Reconciler interface {
	Reconcile(context.Context) error
}

// Catalog runs durable transfer recovery before the catalog's own mount
// checks, so regionfs.Mount never exposes a world with an unresolved move.
type Catalog struct {
	base      regionfs.Catalog
	recovery  Reconciler
	prepareMu sync.Mutex
}

func NewCatalog(base regionfs.Catalog, recovery Reconciler) (*Catalog, error) {
	if base == nil || recovery == nil {
		return nil, errors.New("base catalog and startup reconciler are required")
	}
	return &Catalog{base: base, recovery: recovery}, nil
}

func (c *Catalog) PrepareMount(ctx context.Context) error {
	if c == nil || c.base == nil || c.recovery == nil {
		return errors.New("startup catalog is not configured")
	}
	c.prepareMu.Lock()
	defer c.prepareMu.Unlock()
	if err := c.recovery.Reconcile(ctx); err != nil {
		return fmt.Errorf("region recovery did not complete: %w", err)
	}
	if err := c.base.PrepareMount(ctx); err != nil {
		return fmt.Errorf("catalog mount preflight failed: %w", err)
	}
	return nil
}

func (c *Catalog) Lookup(ctx context.Context, name string) (regionfs.FileMeta, bool, error) {
	return c.base.Lookup(ctx, name)
}

func (c *Catalog) List(ctx context.Context) ([]regionfs.FileMeta, error) {
	return c.base.List(ctx)
}

func (c *Catalog) Restore(ctx context.Context, region string) error {
	return c.base.Restore(ctx, region)
}

func (c *Catalog) PrepareWrite(ctx context.Context, name string) error {
	if base, ok := c.base.(regionfs.WritePreparer); ok {
		return base.PrepareWrite(ctx, name)
	}
	return nil
}

func (c *Catalog) RecordAccess(ctx context.Context, name string) error {
	if base, ok := c.base.(regionfs.AccessRecorder); ok {
		return base.RecordAccess(ctx, name)
	}
	return nil
}

func (c *Catalog) RegionFiles(ctx context.Context, region string) ([]regionfs.FileMeta, error) {
	if base, ok := c.base.(regionfs.RegionLister); ok {
		return base.RegionFiles(ctx, region)
	}
	return c.base.List(ctx)
}
