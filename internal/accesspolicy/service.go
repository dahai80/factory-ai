package accesspolicy

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

var validModes = map[string]bool{
	"disabled": true,
	"manual":   true,
	"read":     true,
	"prepare":  true,
	"execute":  true,
}

func validatePolicy(draft Policy) error {
	if draft.TenantID == "" || draft.Platform == "" || draft.AccountID == "" || draft.Channel == "" || draft.Action == "" || draft.Version < 1 {
		return fmt.Errorf("access policy requires a complete key and positive version")
	}
	if !validModes[draft.Mode] {
		return fmt.Errorf("access policy mode %q is invalid", draft.Mode)
	}
	if draft.RetentionDays < 1 || draft.EvidenceRef == "" || draft.ReviewedBy == "" || draft.ReviewedAt <= 0 || draft.ExpiresAt <= 0 {
		return fmt.Errorf("access policy requires retention, review evidence, reviewer, review time, and expiry")
	}
	if draft.ReviewedAt > time.Now().UTC().Unix() {
		return fmt.Errorf("access policy review time is in the future")
	}
	if draft.RevokedAt != nil {
		return fmt.Errorf("revoked policy cannot be published as active")
	}
	return nil
}

func (s *Service) Publish(ctx context.Context, expectedPrevious int64, draft Policy) (Policy, error) {
	if err := validatePolicy(draft); err != nil {
		return Policy{}, err
	}
	if expectedPrevious < 0 || expectedPrevious >= draft.Version {
		return Policy{}, ErrVersionConflict
	}
	origins, err := json.Marshal(nonNilStrings(draft.AllowedOrigins))
	if err != nil {
		return Policy{}, fmt.Errorf("encode allowed origins: %w", err)
	}
	fields, err := json.Marshal(nonNilStrings(draft.AllowedFields))
	if err != nil {
		return Policy{}, fmt.Errorf("encode allowed fields: %w", err)
	}
	scope, err := json.Marshal(draft.ModelScope)
	if err != nil {
		return Policy{}, fmt.Errorf("encode model scope: %w", err)
	}
	quota, err := json.Marshal(draft.Quota)
	if err != nil {
		return Policy{}, fmt.Errorf("encode quota: %w", err)
	}
	err = s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		var secureDelete int
		if err := tx.QueryRowContext(ctx, "PRAGMA secure_delete").Scan(&secureDelete); err != nil {
			return fmt.Errorf("verify secure_delete before policy publication: %w", err)
		}
		if secureDelete != 1 {
			log.Printf("accesspolicy: publication refused tenant=%s action=%s version=%d secure_delete=%d", draft.TenantID, draft.Action, draft.Version, secureDelete)
			return ErrSensitiveWriteUnsafe
		}
		var current int64
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(CASE WHEN status = 'active' THEN version END), 0) FROM access_policy WHERE tenant_id = ? AND platform = ? AND account_id = ? AND channel = ? AND action = ?`, draft.TenantID, draft.Platform, draft.AccountID, draft.Channel, draft.Action).Scan(&current)
		if err != nil {
			return fmt.Errorf("read active policy version: %w", err)
		}
		if current != expectedPrevious {
			return ErrVersionConflict
		}
		if expectedPrevious > 0 {
			result, err := tx.ExecContext(ctx, `UPDATE access_policy SET status = 'retired' WHERE tenant_id = ? AND platform = ? AND account_id = ? AND channel = ? AND action = ? AND version = ? AND status = 'active'`, draft.TenantID, draft.Platform, draft.AccountID, draft.Channel, draft.Action, expectedPrevious)
			if err != nil {
				return fmt.Errorf("retire previous policy: %w", err)
			}
			rows, err := result.RowsAffected()
			if err != nil || rows != 1 {
				return ErrVersionConflict
			}
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO access_policy (tenant_id, platform, account_id, channel, action, version, status, mode, allowed_origins_json, allowed_fields_json, retention_days, model_scope_json, quota_json, evidence_ref, reviewed_by, reviewed_at, expires_at, revoked_at) VALUES (?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)`, draft.TenantID, draft.Platform, draft.AccountID, draft.Channel, draft.Action, draft.Version, draft.Mode, origins, fields, draft.RetentionDays, scope, quota, draft.EvidenceRef, draft.ReviewedBy, draft.ReviewedAt, draft.ExpiresAt)
		if err != nil {
			return fmt.Errorf("insert active policy version %d: %w", draft.Version, err)
		}
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	log.Printf("accesspolicy: published tenant=%s platform=%s account=%s channel=%s action=%s version=%d evidence_ref=%s", draft.TenantID, draft.Platform, draft.AccountID, draft.Channel, draft.Action, draft.Version, draft.EvidenceRef)
	return clonePolicy(draft), nil
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return append([]string(nil), values...)
}

func clonePolicy(policy Policy) Policy {
	policy.AllowedOrigins = nonNilStrings(policy.AllowedOrigins)
	policy.AllowedFields = nonNilStrings(policy.AllowedFields)
	policy.ModelScope.AllowedBackends = append([]Backend(nil), policy.ModelScope.AllowedBackends...)
	for i := range policy.ModelScope.AllowedBackends {
		policy.ModelScope.AllowedBackends[i].Capabilities = nonNilStrings(policy.ModelScope.AllowedBackends[i].Capabilities)
	}
	if policy.Quota != nil {
		quota := make(map[string]int64, len(policy.Quota))
		for key, value := range policy.Quota {
			quota[key] = value
		}
		policy.Quota = quota
	}
	if policy.RevokedAt != nil {
		value := *policy.RevokedAt
		policy.RevokedAt = &value
	}
	return policy
}

func (s *Service) Authorize(ctx context.Context, key PolicyKey, now time.Time) (Policy, error) {
	row := s.st.ReadDB().QueryRowContext(ctx, `SELECT tenant_id, platform, account_id, channel, action, version, status, mode, allowed_origins_json, allowed_fields_json, retention_days, model_scope_json, quota_json, evidence_ref, reviewed_by, reviewed_at, expires_at, revoked_at FROM access_policy WHERE tenant_id = ? AND platform = ? AND account_id = ? AND channel = ? AND action = ? AND version = ?`, key.TenantID, key.Platform, key.AccountID, key.Channel, key.Action, key.Version)
	var policy Policy
	var status string
	var origins, fields, scope, quota []byte
	var revokedAt sql.NullInt64
	if err := row.Scan(&policy.TenantID, &policy.Platform, &policy.AccountID, &policy.Channel, &policy.Action, &policy.Version, &status, &policy.Mode, &origins, &fields, &policy.RetentionDays, &scope, &quota, &policy.EvidenceRef, &policy.ReviewedBy, &policy.ReviewedAt, &policy.ExpiresAt, &revokedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Policy{}, ErrPolicyNotFound
		}
		return Policy{}, fmt.Errorf("read access policy: %w", err)
	}
	if status == "revoked" || revokedAt.Valid {
		return Policy{}, ErrPolicyRevoked
	}
	if status != "active" {
		return Policy{}, ErrPolicyNotFound
	}
	if policy.ExpiresAt <= now.UTC().Unix() {
		return Policy{}, ErrPolicyExpired
	}
	if err := json.Unmarshal(origins, &policy.AllowedOrigins); err != nil {
		return Policy{}, fmt.Errorf("decode allowed origins: %w", err)
	}
	if err := json.Unmarshal(fields, &policy.AllowedFields); err != nil {
		return Policy{}, fmt.Errorf("decode allowed fields: %w", err)
	}
	if err := json.Unmarshal(scope, &policy.ModelScope); err != nil {
		return Policy{}, fmt.Errorf("decode model scope: %w", err)
	}
	if err := json.Unmarshal(quota, &policy.Quota); err != nil {
		return Policy{}, fmt.Errorf("decode quota: %w", err)
	}
	if revokedAt.Valid {
		value := revokedAt.Int64
		policy.RevokedAt = &value
	}
	return clonePolicy(policy), nil
}

func (s *Service) Intersect(a, b ModelScope) (ModelScope, error) {
	result := ModelScope{
		NoLLM:           a.NoLLM || b.NoLLM,
		LocalOnly:       a.LocalOnly || b.LocalOnly,
		RequireLoopback: a.RequireLoopback || b.RequireLoopback || a.LocalOnly || b.LocalOnly,
		NoCache:         a.NoCache || b.NoCache,
	}
	if result.NoLLM {
		result.AllowedBackends = []Backend{}
		result.GatewayProofRef = ""
		result.GatewayExpiresAt = 0
		return result, nil
	}
	if len(a.AllowedBackends) == 0 || len(b.AllowedBackends) == 0 {
		return ModelScope{}, fmt.Errorf("model scope requires explicit backend intersection")
	}
	right := make(map[string]Backend, len(b.AllowedBackends))
	for _, backend := range b.AllowedBackends {
		if _, exists := right[backend.ID]; exists {
			return ModelScope{}, fmt.Errorf("duplicate backend id %q", backend.ID)
		}
		right[backend.ID] = backend
	}
	seen := make(map[string]bool)
	for _, left := range a.AllowedBackends {
		if seen[left.ID] {
			return ModelScope{}, fmt.Errorf("duplicate backend id %q", left.ID)
		}
		seen[left.ID] = true
		matching, ok := right[left.ID]
		if !ok {
			continue
		}
		backend, err := intersectBackend(left, matching)
		if err != nil {
			return ModelScope{}, err
		}
		if result.LocalOnly || result.RequireLoopback {
			if err := requireLoopback(backend.URL); err != nil {
				return ModelScope{}, err
			}
		}
		if result.NoCache {
			if err := requireNoCache(backend); err != nil {
				return ModelScope{}, err
			}
		}
		result.AllowedBackends = append(result.AllowedBackends, backend)
	}
	if len(result.AllowedBackends) == 0 {
		return ModelScope{}, fmt.Errorf("model scope backend intersection is empty")
	}
	return result, nil
}

func intersectBackend(a, b Backend) (Backend, error) {
	if a.URL != b.URL || a.Verified != b.Verified || a.CapabilitiesSet != b.CapabilitiesSet {
		return Backend{}, fmt.Errorf("backend %q capability declarations conflict", a.ID)
	}
	capabilities := make(map[string]bool, len(b.Capabilities))
	for _, capability := range b.Capabilities {
		capabilities[capability] = true
	}
	result := Backend{ID: a.ID, URL: a.URL, Verified: a.Verified, CapabilitiesSet: a.CapabilitiesSet}
	for _, capability := range a.Capabilities {
		if capabilities[capability] {
			result.Capabilities = append(result.Capabilities, capability)
		}
	}
	return result, nil
}

func requireLoopback(rawURL string) error {
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil {
		return fmt.Errorf("local model backend must be an http(s) loopback URL")
	}
	hostname := parsed.Hostname()
	if strings.EqualFold(hostname, "localhost") {
		return nil
	}
	ip := net.ParseIP(hostname)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("local model backend %q is not loopback", hostname)
	}
	return nil
}

func requireNoCache(backend Backend) error {
	if !backend.Verified || !backend.CapabilitiesSet {
		return ErrUnknownCapability
	}
	capabilities := make(map[string]bool, len(backend.Capabilities))
	for _, capability := range backend.Capabilities {
		capabilities[capability] = true
	}
	for _, required := range []string{"no_cache", "no_persistent_kv", "no_prefix_reuse"} {
		if !capabilities[required] {
			return ErrUnknownCapability
		}
	}
	return nil
}

func (s *Service) AuthorizeModel(_ context.Context, _ ModelScope, _ time.Time) (ModelScope, error) {
	return ModelScope{}, ErrGatewayUnverified
}
