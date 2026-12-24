package ownership

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// Service owns the ownership tables. All mutations run in one write
// transaction with conditional updates; the epoch floor is independent and
// never decreases.
type Service struct {
	st *store.Store
}

// New returns an ownership service over st.
func New(st *store.Store) *Service { return &Service{st: st} }

func (s *Service) floor(ctx context.Context, tenantID, typ, key string) (int64, error) {
	var floor int64
	err := s.st.DB().QueryRowContext(ctx, "SELECT floor_epoch FROM ownership_epoch_floor WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", tenantID, typ, key).Scan(&floor)
	if err == nil {
		return floor, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return 0, err
}

func (s *Service) raiseFloor(ctx context.Context, tx store.WriteTx, tenantID, typ, key string, epoch int64, disqualifyLegacy bool, now time.Time) error {
	flag := 0
	if disqualifyLegacy {
		flag = 1
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO ownership_epoch_floor (tenant_id, resource_type, resource_key, floor_epoch, legacy_disqualified, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (tenant_id, resource_type, resource_key) DO UPDATE SET
floor_epoch = MAX(floor_epoch, excluded.floor_epoch),
legacy_disqualified = MAX(legacy_disqualified, excluded.legacy_disqualified),
updated_at = excluded.updated_at`, tenantID, typ, key, epoch, flag, now.Unix()); err != nil {
		return fmt.Errorf("ownership: raise floor: %w", err)
	}
	return nil
}

func (s *Service) legacyDisqualified(ctx context.Context, tx store.WriteTx, tenantID, typ, key string) (bool, error) {
	var flag int
	err := tx.QueryRowContext(ctx, "SELECT legacy_disqualified FROM ownership_epoch_floor WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", tenantID, typ, key).Scan(&flag)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return flag == 1, nil
}

func (s *Service) declare(ctx context.Context, tx store.WriteTx, tenantID string, r Resource, now time.Time) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO ownership_declaration (tenant_id, resource_type, resource_key, epoch, snapshot_json, declared_at) VALUES (?, ?, ?, ?, ?, ?)", tenantID, r.Type, r.Key, r.Epoch, string(raw), now.Unix()); err != nil {
		return fmt.Errorf("ownership: declaration write: %w", err)
	}
	return nil
}

func (s *Service) getTx(ctx context.Context, tx store.WriteTx, tenantID, typ, key string, res *Resource) error {
	err := tx.QueryRowContext(ctx, "SELECT resource_type, resource_key, owner, publisher, status, epoch, lease_until FROM ownership_resource WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", tenantID, typ, key).
		Scan(&res.Type, &res.Key, &res.Owner, &res.Publisher, &res.Status, &res.Epoch, &res.LeaseUntil)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	return nil
}

func (s *Service) floorTx(ctx context.Context, tx store.WriteTx, tenantID, typ, key string) (int64, error) {
	var floor int64
	err := tx.QueryRowContext(ctx, "SELECT floor_epoch FROM ownership_epoch_floor WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", tenantID, typ, key).Scan(&floor)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return floor, nil
}

// Issue grants a new generation. Rules: epoch must exceed the persisted
// floor; the resource must be unowned; quarantined resources accept no
// automatic takeover; the legacy publisher is eligible only before cutover.
func (s *Service) Issue(ctx context.Context, req IssueRequest) (Resource, error) {
	var res Resource
	if req.TenantID == "" || req.Type == "" || req.Key == "" || req.Owner == "" || req.Publisher == "" || req.Epoch <= 0 {
		return res, fmt.Errorf("%w: tenant, type, key, owner, publisher and positive epoch are required", ErrInvalidRequest)
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	lease := req.LeaseSeconds
	if lease <= 0 {
		lease = DefaultLeaseSeconds
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur)
		if err != nil && err != ErrNotFound {
			return err
		}
		if err == nil && cur.Status == StatusQuarantined {
			return fmt.Errorf("%w: quarantined resource requires operator reset", ErrStatusDenied)
		}
		if err == nil && cur.Status != StatusUnowned {
			return fmt.Errorf("%w: %s resource is held", ErrStatusDenied, cur.Status)
		}
		// The flag lives in the independent floor table: read it even when
		// the resource row is missing so a purged row cannot resurrect the
		// legacy publisher.
		disqualified, derr := s.legacyDisqualified(ctx, tx, req.TenantID, req.Type, req.Key)
		if derr != nil {
			return derr
		}
		if req.Publisher != PublisherFactoryAI && disqualified {
			return fmt.Errorf("%w: legacy publisher disqualified on this resource", ErrPublisherDenied)
		}
		floor, err := s.floorTx(ctx, tx, req.TenantID, req.Type, req.Key)
		if err != nil {
			return err
		}
		if req.Epoch <= floor {
			return fmt.Errorf("%w: epoch %d floor %d", ErrEpochBelowFloor, req.Epoch, floor)
		}
		if err := s.raiseFloor(ctx, tx, req.TenantID, req.Type, req.Key, req.Epoch, false, now); err != nil {
			return err
		}
		leaseUntil := now.Unix() + lease
		if _, err := tx.ExecContext(ctx, `INSERT INTO ownership_resource (tenant_id, resource_type, resource_key, owner, publisher, status, epoch, lease_until, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (tenant_id, resource_type, resource_key) DO UPDATE SET
owner = excluded.owner, publisher = excluded.publisher, status = excluded.status,
epoch = excluded.epoch, lease_until = excluded.lease_until, updated_at = excluded.updated_at`,
			req.TenantID, req.Type, req.Key, req.Owner, req.Publisher, StatusActive, req.Epoch, leaseUntil, now.Unix()); err != nil {
			return fmt.Errorf("ownership: issue: %w", err)
		}
		res = Resource{Type: req.Type, Key: req.Key, Owner: req.Owner, Publisher: req.Publisher, Status: StatusActive, Epoch: req.Epoch, LeaseUntil: leaseUntil}
		return s.declare(ctx, tx, req.TenantID, res, now)
	})
	if err == nil {
		log.Printf("ownership: issued tenant=%s %s/%s owner=%s epoch=%d publisher=%s lease=%d", req.TenantID, req.Type, req.Key, req.Owner, req.Epoch, req.Publisher, lease)
	}
	return res, err
}

// Renew extends the current holder's lease. Expired holders cannot
// self-renew: after expiry a fresh generation must be issued.
func (s *Service) Renew(ctx context.Context, req RenewRequest) (Resource, error) {
	var res Resource
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if cur.Owner != req.Owner || cur.Epoch != req.Epoch {
			return fmt.Errorf("%w: owner=%q epoch=%d vs current owner=%q epoch=%d", ErrNotOwner, req.Owner, req.Epoch, cur.Owner, cur.Epoch)
		}
		if cur.Status != StatusActive && cur.Status != StatusDraining {
			return fmt.Errorf("%w: %s", ErrStatusDenied, cur.Status)
		}
		if cur.LeaseUntil <= now.Unix() {
			return fmt.Errorf("%w: lease_until=%d now=%d", ErrLeaseExpired, cur.LeaseUntil, now.Unix())
		}
		lease := req.LeaseSeconds
		if lease <= 0 {
			lease = DefaultRenewSeconds
		}
		leaseUntil := now.Unix() + lease
		update, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET lease_until = ?, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ? AND owner = ? AND epoch = ? AND lease_until > ?",
			leaseUntil, now.Unix(), req.TenantID, req.Type, req.Key, req.Owner, req.Epoch, now.Unix())
		if err != nil {
			return err
		}
		if n, _ := update.RowsAffected(); n != 1 {
			return fmt.Errorf("%w: renew lost the conditional update", ErrLeaseExpired)
		}
		res = cur
		res.LeaseUntil = leaseUntil
		return s.declare(ctx, tx, req.TenantID, res, now)
	})
	return res, err
}

// Revoke clears ownership, raises the floor to at least the current epoch,
// and disqualifies the legacy publisher on this resource (old CLI stops
// being able to re-issue regardless of the epoch it claims).
func (s *Service) Revoke(ctx context.Context, req RevokeRequest) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, owner = '', lease_until = 0, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", StatusUnowned, now.Unix(), req.TenantID, req.Type, req.Key); err != nil {
			return err
		}
		if err := s.raiseFloor(ctx, tx, req.TenantID, req.Type, req.Key, cur.Epoch, true, now); err != nil {
			return err
		}
		log.Printf("ownership: revoked tenant=%s %s/%s actor=%s reason=%s epoch=%d", req.TenantID, req.Type, req.Key, req.Actor, req.Reason, cur.Epoch)
		return nil
	})
}

// Quarantine forbids every automatic path (authorize, renew, issue) until an
// operator explicitly resets the resource.
func (s *Service) Quarantine(ctx context.Context, req QuarantineRequest) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ?", StatusQuarantined, now.Unix(), req.TenantID, req.Type, req.Key); err != nil {
			return err
		}
		if err := s.raiseFloor(ctx, tx, req.TenantID, req.Type, req.Key, cur.Epoch, true, now); err != nil {
			return err
		}
		log.Printf("ownership: quarantined tenant=%s %s/%s actor=%s reason=%s", req.TenantID, req.Type, req.Key, req.Actor, req.Reason)
		return nil
	})
}

// Reset is the explicit operator exit from quarantine: status returns to
// unowned. Floors and the legacy-disqualification flag stay untouched, so a
// fresh Issue still needs a new epoch.
func (s *Service) Reset(ctx context.Context, req ResetRequest) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var cur Resource
		if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
			return err
		}
		if cur.Status != StatusQuarantined {
			return fmt.Errorf("%w: reset from %s", ErrStatusDenied, cur.Status)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, owner = '', lease_until = 0, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ? AND status = ?", StatusUnowned, now.Unix(), req.TenantID, req.Type, req.Key, StatusQuarantined); err != nil {
			return err
		}
		log.Printf("ownership: reset tenant=%s %s/%s actor=%s", req.TenantID, req.Type, req.Key, req.Actor)
		return nil
	})
}

// BeginDrain moves active to draining: new effects are denied while
// in-flight leases renew until drained.
func (s *Service) BeginDrain(ctx context.Context, req DrainRequest) error {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		update, err := tx.ExecContext(ctx, "UPDATE ownership_resource SET status = ?, updated_at = ? WHERE tenant_id = ? AND resource_type = ? AND resource_key = ? AND status = ?", StatusDraining, now.Unix(), req.TenantID, req.Type, req.Key, StatusActive)
		if err != nil {
			return err
		}
		if n, _ := update.RowsAffected(); n != 1 {
			var cur Resource
			if err := s.getTx(ctx, tx, req.TenantID, req.Type, req.Key, &cur); err != nil {
				return err
			}
			return fmt.Errorf("%w: drain from %s", ErrStatusDenied, cur.Status)
		}
		log.Printf("ownership: draining tenant=%s %s/%s actor=%s", req.TenantID, req.Type, req.Key, req.Actor)
		return nil
	})
}

// Authorize is the fail-closed guard every entry point calls before
// collecting, bidding, or sending on a resource: declaration snapshot must
// exist and match the database field-by-field, holder must be active with a
// valid lease, and the epoch must exceed the persisted floor.
func (s *Service) Authorize(ctx context.Context, req AuthorizeRequest) error {
	snap := req.Snapshot
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	if snap.Type == "" || snap.Key == "" {
		return fmt.Errorf("%w: snapshot type and key required", ErrInvalidRequest)
	}
	// Row, declaration, and floor are read in one transaction so a
	// concurrent Revoke/Rollback/Quarantine commit cannot land between the
	// reads and grant authorization against a pre-revoke state.
	var cur Resource
	var raw []byte
	var floor int64
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if err := s.getTx(ctx, tx, req.TenantID, snap.Type, snap.Key, &cur); err != nil {
			if err == ErrNotFound {
				return fmt.Errorf("%w: no resource row", ErrDeclarationMissing)
			}
			return err
		}
		if err := tx.QueryRowContext(ctx, "SELECT snapshot_json FROM ownership_declaration WHERE tenant_id = ? AND resource_type = ? AND resource_key = ? AND epoch = ?", req.TenantID, snap.Type, snap.Key, snap.Epoch).Scan(&raw); err != nil {
			return fmt.Errorf("%w: no declaration for epoch %d", ErrDeclarationMissing, snap.Epoch)
		}
		var ferr error
		floor, ferr = s.floorTx(ctx, tx, req.TenantID, snap.Type, snap.Key)
		return ferr
	})
	if err != nil {
		return err
	}
	var stored Snapshot
	if err := json.Unmarshal(raw, &stored); err != nil {
		return fmt.Errorf("%w: corrupt declaration: %v", ErrDeclarationMismatch, err)
	}
	stored.DeclaredAt = 0
	want := snap
	want.DeclaredAt = 0
	if stored != want {
		return fmt.Errorf("%w: declaration snapshot differs from database", ErrDeclarationMismatch)
	}
	if cur.Status != StatusActive {
		return fmt.Errorf("%w: status=%s", ErrStatusDenied, cur.Status)
	}
	if cur.Owner != snap.Owner {
		return fmt.Errorf("%w: owner=%q", ErrNotOwner, cur.Owner)
	}
	if cur.Epoch != snap.Epoch {
		return fmt.Errorf("%w: epoch %d vs current %d", ErrDeclarationMismatch, snap.Epoch, cur.Epoch)
	}
	if cur.LeaseUntil <= now.Unix() {
		return fmt.Errorf("%w: lease_until=%d", ErrLeaseExpired, cur.LeaseUntil)
	}
	if cur.Epoch < floor {
		return fmt.Errorf("%w: epoch %d floor %d", ErrEpochBelowFloor, cur.Epoch, floor)
	}
	return nil
}

// Get returns the current resource row.
func (s *Service) Get(ctx context.Context, tenantID, typ, key string) (Resource, error) {
	var res Resource
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		return s.getTx(ctx, tx, tenantID, typ, key, &res)
	})
	return res, err
}
