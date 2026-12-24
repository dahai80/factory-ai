package compliance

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

// Service persists approvals and performs final rechecks. Approvals bind
// actor/action/target/payload/policy/validity and acknowledged review IDs;
// there is no global exemption.
type Service struct {
	st *store.Store
	sc *Scanner
}

func NewService(st *store.Store, sc *Scanner) *Service {
	return &Service{st: st, sc: sc}
}

// Scan runs the scanner and persists the verdict so Approve can only honor
// decisions a real server-side scan produced for the exact payload.
func (s *Service) Scan(ctx context.Context, req ScanRequest) (Verdict, error) {
	v, err := s.sc.Scan(ctx, req)
	if err != nil {
		return v, err
	}
	if err := s.persistVerdict(ctx, req, v); err != nil {
		return v, err
	}
	return v, nil
}

func (s *Service) persistVerdict(ctx context.Context, req ScanRequest, v Verdict) error {
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO compliance_scan (tenant_id, action, target, payload_hash, policy_version, rules_version, decision, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(tenant_id, action, target, payload_hash) DO UPDATE SET decision = excluded.decision, policy_version = excluded.policy_version, rules_version = excluded.rules_version, created_at = excluded.created_at`,
			req.TenantID, req.Action, req.Target, v.PayloadHash, v.PolicyVersion, v.RulesVersion, v.Decision, time.Now().UTC().Unix())
		if err != nil {
			return fmt.Errorf("persist scan verdict: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("compliance: %w", err)
	}
	return nil
}

// Approve persists one human approval for the exact verdict the operator
// saw. Block verdicts are never approvable; acknowledged IDs must be a
// subset of the presented current review IDs.
func (s *Service) Approve(ctx context.Context, req ApprovalRequest) (Approval, error) {
	var ap Approval
	if req.TenantID == "" || req.Action == "" || req.Target == "" || req.PayloadHash == "" || req.Actor == "" {
		return ap, ErrInvalidApproval
	}
	now := time.Now().UTC().Unix()
	if req.ValidUntil <= now {
		return ap, fmt.Errorf("%w: valid_until %d <= now %d", ErrExpiredApproval, req.ValidUntil, now)
	}
	if req.Decision == DecBlock {
		return ap, ErrBlockNotApprovable
	}
	if req.Decision != DecPass && req.Decision != DecReview {
		return ap, fmt.Errorf("%w: decision %q", ErrInvalidApproval, req.Decision)
	}
	cur := map[string]bool{}
	for _, id := range req.CurrentReviewIDs {
		cur[id] = true
	}
	for _, id := range req.AcknowledgedReviewIDs {
		if !cur[id] {
			return ap, fmt.Errorf("%w: %s", ErrUnknownAcknowledged, id)
		}
	}
	ackJSON, err := json.Marshal(req.AcknowledgedReviewIDs)
	if err != nil {
		return ap, fmt.Errorf("compliance: marshal acks: %w", err)
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var scanDecision, scanPol, scanRules string
		err := tx.QueryRowContext(ctx, "SELECT decision, policy_version, rules_version FROM compliance_scan WHERE tenant_id = ? AND action = ? AND target = ? AND payload_hash = ?", req.TenantID, req.Action, req.Target, req.PayloadHash).Scan(&scanDecision, &scanPol, &scanRules)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: no server-side scan recorded for payload %s", ErrNoScanVerdict, req.PayloadHash[:min(len(req.PayloadHash), 12)])
		}
		if err != nil {
			return fmt.Errorf("read persisted scan verdict: %w", err)
		}
		if scanDecision != req.Decision || scanPol != req.PolicyVersion || scanRules != req.RulesVersion {
			return fmt.Errorf("%w: approval decision/versions must match the persisted scan (scan decision=%s policy=%s rules=%s)", ErrNoScanVerdict, scanDecision, scanPol, scanRules)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO compliance_approval (tenant_id, action, target, payload_hash, policy_version, rules_version, acknowledged_review_ids, valid_until, actor, decision, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(tenant_id, action, target, payload_hash) DO UPDATE SET acknowledged_review_ids = excluded.acknowledged_review_ids, policy_version = excluded.policy_version, rules_version = excluded.rules_version, valid_until = excluded.valid_until, actor = excluded.actor, decision = excluded.decision, updated_at = excluded.updated_at`,
			req.TenantID, req.Action, req.Target, req.PayloadHash, req.PolicyVersion, req.RulesVersion, string(ackJSON), req.ValidUntil, req.Actor, req.Decision, now, now)
		if err != nil {
			return fmt.Errorf("persist approval: %w", err)
		}
		return tx.QueryRowContext(ctx, "SELECT rowid, created_at, updated_at FROM compliance_approval WHERE tenant_id = ? AND action = ? AND target = ? AND payload_hash = ?", req.TenantID, req.Action, req.Target, req.PayloadHash).Scan(&ap.ID, &ap.CreatedAt, &ap.UpdatedAt)
	})
	if err != nil {
		return ap, err
	}
	ap.TenantID = req.TenantID
	ap.Action = req.Action
	ap.Target = req.Target
	ap.PayloadHash = req.PayloadHash
	ap.PolicyVersion = req.PolicyVersion
	ap.RulesVersion = req.RulesVersion
	ap.AcknowledgedReviewIDs = req.AcknowledgedReviewIDs
	ap.ValidUntil = req.ValidUntil
	log.Printf("compliance: approval persisted tenant=%s action=%s payload=%s acks=%d actor=%s", req.TenantID, req.Action, req.PayloadHash[:12], len(req.AcknowledgedReviewIDs), req.Actor)
	return ap, nil
}

// Recheck reruns Tier 1 first (any hit blocks), then computes
// current - acknowledged. An approval reuses its acknowledgements only for
// the identical payload, action, target and policy version.
func (s *Service) Recheck(ctx context.Context, req RecheckRequest) (Verdict, error) {
	v, err := s.sc.Scan(ctx, req.Scan)
	if err != nil {
		return v, err
	}
	if err := s.persistVerdict(ctx, req.Scan, v); err != nil {
		return v, err
	}
	if v.Decision == DecBlock {
		return v, nil
	}
	var ackJSON string
	var validUntil int64
	var polVer string
	err = s.st.ReadDB().QueryRowContext(ctx, "SELECT acknowledged_review_ids, valid_until, policy_version FROM compliance_approval WHERE tenant_id = ? AND action = ? AND target = ? AND payload_hash = ?", req.TenantID, req.Action, req.Target, v.PayloadHash).Scan(&ackJSON, &validUntil, &polVer)
	if errors.Is(err, sql.ErrNoRows) {
		// New payload (or target/action change): no acknowledgement reuse.
		return v, nil
	}
	if err != nil {
		return v, fmt.Errorf("compliance: read approval: %w", err)
	}
	if polVer != v.PolicyVersion || validUntil < time.Now().UTC().Unix() {
		log.Printf("compliance: approval invalidated policy=%s/%s valid_until=%d payload=%s", polVer, v.PolicyVersion, validUntil, v.PayloadHash[:12])
		return v, nil
	}
	var acknowledged []string
	if err := json.Unmarshal([]byte(ackJSON), &acknowledged); err != nil {
		return v, fmt.Errorf("compliance: decode acks: %w", err)
	}
	ackSet := map[string]bool{}
	for _, id := range acknowledged {
		ackSet[id] = true
	}
	var unacked []string
	for _, id := range v.CurrentReviewIDs {
		if !ackSet[id] {
			unacked = append(unacked, id)
		}
	}
	v.AcknowledgedReviewIDs = acknowledged
	v.ValidUntil = validUntil
	if len(unacked) > 0 {
		v.Decision = DecReview
		return v, nil
	}
	v.Decision = DecPass
	// Rules-only upgrade: a clean equivalent pass preserves the approval and
	// records the new rules version.
	if polVer == v.PolicyVersion && ackJSON != "" {
		if _, err := s.st.WriteDB().ExecContext(ctx, "UPDATE compliance_approval SET rules_version = ?, updated_at = ? WHERE tenant_id = ? AND action = ? AND target = ? AND payload_hash = ? AND rules_version <> ?", v.RulesVersion, time.Now().UTC().Unix(), req.TenantID, req.Action, req.Target, v.PayloadHash, v.RulesVersion); err != nil {
			return v, fmt.Errorf("compliance: update rules version: %w", err)
		}
	}
	return v, nil
}

// LatestPass is the fail-closed guard the operations begin methods use to
// compare the latest pass atomically against the current policy and rules
// versions.
func (s *Service) LatestPass(ctx context.Context, tenantID, action, target, payloadHash, policyVersion, rulesVersion string, now time.Time) error {
	var validUntil int64
	var polVer, ruleVer string
	err := s.st.ReadDB().QueryRowContext(ctx, "SELECT valid_until, policy_version, rules_version FROM compliance_approval WHERE tenant_id = ? AND action = ? AND target = ? AND payload_hash = ?", tenantID, action, target, payloadHash).Scan(&validUntil, &polVer, &ruleVer)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: payload=%s", ErrNoValidPass, payloadHash[:min(len(payloadHash), 12)])
	}
	if err != nil {
		return fmt.Errorf("compliance: read latest pass: %w", err)
	}
	if validUntil < now.Unix() {
		return fmt.Errorf("%w: expired valid_until=%d", ErrNoValidPass, validUntil)
	}
	if polVer != policyVersion || ruleVer != rulesVersion {
		return fmt.Errorf("%w: version mismatch policy=%s/%s rules=%s/%s", ErrNoValidPass, polVer, policyVersion, ruleVer, rulesVersion)
	}
	return nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
