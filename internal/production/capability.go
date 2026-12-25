package production

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

var ErrCapabilityUnverified = errors.New("production executor capability is not verified")

type Capability struct {
	TenantID        string    `json:"tenant_id"`
	Executor        string    `json:"executor"`
	ExecutorVersion string    `json:"executor_version"`
	Environment     string    `json:"environment"`
	Action          string    `json:"action"`
	Status          string    `json:"status"`
	VerifiedAt      time.Time `json:"verified_at"`
	EvidenceRef     string    `json:"evidence_ref"`
}

func (s *Service) RecordCapability(ctx context.Context, capability Capability) error {
	if capability.TenantID == "" || capability.Executor == "" || capability.ExecutorVersion == "" || capability.Environment == "" || capability.Action == "" || capability.EvidenceRef == "" {
		return ErrCapabilityUnverified
	}
	if capability.Status != "unsupported" && capability.Status != "unverified" && capability.Status != "verified" {
		return ErrCapabilityUnverified
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO production_capability (tenant_id, executor, executor_version, environment, action, status, verified_at, evidence_ref, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", capability.TenantID, capability.Executor, capability.ExecutorVersion, capability.Environment, capability.Action, capability.Status, capability.VerifiedAt.UTC().Unix(), capability.EvidenceRef, time.Now().UTC().Unix())
		return err
	})
}

func (s *Service) RequireCapability(ctx context.Context, capability Capability) error {
	var status string
	err := s.st.ReadDB().QueryRowContext(ctx, "SELECT status FROM production_capability WHERE tenant_id = ? AND executor = ? AND executor_version = ? AND environment = ? AND action = ?", capability.TenantID, capability.Executor, capability.ExecutorVersion, capability.Environment, capability.Action).Scan(&status)
	if err != nil || status != "verified" {
		return fmt.Errorf("%w: executor=%s action=%s", ErrCapabilityUnverified, capability.Executor, capability.Action)
	}
	return nil
}
