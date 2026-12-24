package ownership

import (
	"context"
	"fmt"
	"time"
)

// Guard is the fail-closed check every execution entry point (Console,
// CLI, watcher, collector) calls before touching a shared resource. It
// binds the caller's publisher identity so a stale binary cannot present
// someone else's declaration.
type Guard struct {
	svc       *Service
	publisher string
}

// NewGuard returns a guard for one publisher identity.
func NewGuard(svc *Service, publisher string) *Guard {
	return &Guard{svc: svc, publisher: publisher}
}

// Check authorizes the presented declaration snapshot for the guard's
// publisher. Any missing, corrupt, expired, rolled-back, or mismatched
// declaration denies. Executers cannot self-renew: renewal goes through
// Service.Renew with the holder identity only.
func (g *Guard) Check(ctx context.Context, tenantID string, snap Snapshot, now time.Time) error {
	if g.publisher == "" {
		return fmt.Errorf("%w: guard has no publisher identity", ErrPublisherDenied)
	}
	if snap.Publisher != g.publisher {
		return fmt.Errorf("%w: declaration publisher %q != guard publisher %q", ErrDeclarationMismatch, snap.Publisher, g.publisher)
	}
	return g.svc.Authorize(ctx, AuthorizeRequest{TenantID: tenantID, Snapshot: snap, Now: now})
}
