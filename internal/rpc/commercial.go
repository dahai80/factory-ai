package rpc

// V2.2.1 commercial control-plane methods (plan Task 10): policy, commercial
// intents, production correlation, operations lifecycle, compliance,
// evidence, ownership, ledger, pilot import, and business reporting. Every
// backend fails closed until SetCommercialBackends registers it; responses
// expose references and status only, never credentials or sensitive bodies.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/accesspolicy"
	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/evidence"
	"github.com/dahai80/factory-ai/internal/ledger"
	"github.com/dahai80/factory-ai/internal/operations"
	"github.com/dahai80/factory-ai/internal/ownership"
	"github.com/dahai80/factory-ai/internal/pilot"
	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/report"
)

// CommercialBackends is the V2.2.1 backend set. All fields optional; every
// consumer checks its own nil and fails closed.
type CommercialBackends struct {
	Policies   *accesspolicy.Service
	Commercial *commercial.Service
	Production *production.Service
	Operations *operations.Service
	Compliance *compliance.Service
	Evidence   *evidence.Store
	Ownership  *ownership.Service
	Ledger     *ledger.Ledger
	Pilot      *pilot.Service
	Business   *report.BusinessService
}

// Pinned fail-closed errors: a method without its backend is a server
// configuration error, never an empty success.
var (
	errNoPolicies   = &rpcError{codeServer, "access policy service not initialized"}
	errNoCommercial = &rpcError{codeServer, "commercial service not initialized"}
	errNoProduction = &rpcError{codeServer, "production service not initialized"}
	errNoOperations = &rpcError{codeServer, "operations service not initialized"}
	errNoCompliance = &rpcError{codeServer, "compliance service not initialized"}
	errNoEvidence   = &rpcError{codeServer, "evidence store not initialized"}
	errNoOwnership  = &rpcError{codeServer, "ownership service not initialized"}
	errNoLedger     = &rpcError{codeServer, "ledger service not initialized"}
	errNoPilot      = &rpcError{codeServer, "pilot service not initialized"}
	errNoBusiness   = &rpcError{codeServer, "business report service not initialized"}
)

// SetCommercialBackends registers the V2.2.1 backend set. Safe to call
// before Serve; unregistered methods fail closed until it is set.
func (s *Service) SetCommercialBackends(b CommercialBackends) {
	s.backends = b
	log.Printf("rpc: commercial backends registered")
}

// nowParam parses an optional RFC3339 timestamp; zero time when absent.
func nowParam(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339, raw)
}

// requireNow parses a required RFC3339 timestamp.
func requireNow(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, invalidParam("now is required (RFC3339)")
	}
	return time.Parse(time.RFC3339, raw)
}

// --- policy.* ---

func (s *Service) policyPublish(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Policies == nil {
		return nil, errNoPolicies
	}
	var p struct {
		ExpectedPrevious int64               `json:"expected_previous"`
		Draft            accesspolicy.Policy `json:"draft"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Policies.Publish(ctx, p.ExpectedPrevious, p.Draft)
}

func (s *Service) policyAuthorize(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Policies == nil {
		return nil, errNoPolicies
	}
	var p struct {
		accesspolicy.PolicyKey
		Now string `json:"now"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	now, err := nowParam(p.Now)
	if err != nil {
		return nil, invalidParam("now: %v", err)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Policies.Authorize(ctx, p.PolicyKey, now)
}

func (s *Service) policyPurge(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Policies == nil {
		return nil, errNoPolicies
	}
	var p struct {
		Request accesspolicy.PurgeRequest `json:"request"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Policies.Purge(ctx, p.Request)
}

// --- commercial.* ---

func (s *Service) commercialBid(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.BidRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.CreateBid(ctx, p)
}

func (s *Service) commercialDelivery(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.DeliveryRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.CreateDelivery(ctx, p)
}

func (s *Service) commercialExternalAction(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.ExternalActionRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.CreateExternalAction(ctx, p)
}

func (s *Service) commercialTransition(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.TransitionRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.Transition(ctx, p)
}

func (s *Service) commercialFreeze(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.FreezeRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.Freeze(ctx, p)
}

func (s *Service) commercialRegisterProduction(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Commercial == nil {
		return nil, errNoCommercial
	}
	var p commercial.ProductionRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Commercial.RegisterProduction(ctx, p)
}

// --- production.* ---

func (s *Service) productionStart(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Production == nil {
		return nil, errNoProduction
	}
	var p production.StartRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Production.Start(ctx, p)
}

func (s *Service) productionLookup(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Production == nil {
		return nil, errNoProduction
	}
	var p struct {
		TenantID string `json:"tenant_id"`
		RunID    string `json:"run_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Production.Lookup(ctx, production.CorrelationKey{TenantID: p.TenantID, RunID: p.RunID})
}

func (s *Service) productionCancel(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Production == nil {
		return nil, errNoProduction
	}
	var p struct {
		TenantID string `json:"tenant_id"`
		RunID    string `json:"run_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Production.Cancel(ctx, production.CorrelationKey{TenantID: p.TenantID, RunID: p.RunID})
}

func (s *Service) productionCapability(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Production == nil {
		return nil, errNoProduction
	}
	var p production.Capability
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Production.RecordCapability(ctx, p); err != nil {
		return nil, err
	}
	return map[string]string{"status": p.Status}, nil
}

// --- operation.* ---

func (s *Service) operationReserve(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.ReserveRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.Reserve(ctx, p)
}

func (s *Service) operationGet(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p struct {
		TenantID    string `json:"tenant_id"`
		OperationID string `json:"operation_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.Get(ctx, p.TenantID, p.OperationID)
}

func (s *Service) operationPreflight(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.PreflightRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.PreflightCheck(ctx, p)
}

func (s *Service) operationBeginDispatch(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.DispatchRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Operations.BeginDispatch(ctx, p)
}

func (s *Service) operationMarkDispatchLost(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.LostRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Operations.MarkDispatchLost(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"marked": true}, nil
}

func (s *Service) operationRecordPreview(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.PreviewRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Operations.RecordPreview(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"recorded": true}, nil
}

func (s *Service) operationAbandonPreview(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.AbandonRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Operations.AbandonPreview(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"abandoned": true}, nil
}

func (s *Service) operationBeginManualHandoff(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.HandoffRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.BeginManualHandoff(ctx, p)
}

func (s *Service) operationReconcile(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.ReconcileRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.Reconcile(ctx, p)
}

func (s *Service) operationExpireReviews(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Operations == nil {
		return nil, errNoOperations
	}
	var p operations.ExpireRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Operations.ExpireReviews(ctx, p)
}

// --- compliance.* ---

func decodeComplianceScanParams(params json.RawMessage) (compliance.ScanRequest, error) {
	var p struct {
		TenantID      string            `json:"tenant_id"`
		Action        string            `json:"action"`
		Target        string            `json:"target"`
		PolicyVersion string            `json:"policy_version"`
		ApprovedSlots []compliance.Slot `json:"approved_slots"`
		ObservedSlots []compliance.Slot `json:"observed_slots"`
		Artifacts     []struct {
			Name        string `json:"name"`
			ContentB64  string `json:"content_b64"`
			SOWDeclared bool   `json:"sow_declared"`
		} `json:"artifacts"`
	}
	if err := decodeParams(params, &p); err != nil {
		return compliance.ScanRequest{}, err
	}
	req := compliance.ScanRequest{
		TenantID: p.TenantID, Action: p.Action, Target: p.Target,
		PolicyVersion: p.PolicyVersion, ApprovedSlots: p.ApprovedSlots, ObservedSlots: p.ObservedSlots,
	}
	for _, a := range p.Artifacts {
		raw, err := base64.StdEncoding.DecodeString(a.ContentB64)
		if err != nil {
			return compliance.ScanRequest{}, invalidParam("artifact %s content_b64: %v", a.Name, err)
		}
		req.Artifacts = append(req.Artifacts, compliance.ArtifactInput{
			Name: a.Name, Content: bytes.NewReader(raw), SOWDeclared: a.SOWDeclared,
		})
	}
	return req, nil
}

func (s *Service) complianceScan(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Compliance == nil {
		return nil, errNoCompliance
	}
	req, err := decodeComplianceScanParams(params)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	// Persisting scan: the verdict lands in compliance_scan so approve can
	// only honor decisions a real server-side scan produced.
	return b.Compliance.Scan(ctx, req)
}

func (s *Service) complianceRecheck(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Compliance == nil {
		return nil, errNoCompliance
	}
	var p struct {
		TenantID string          `json:"tenant_id"`
		Action   string          `json:"action"`
		Target   string          `json:"target"`
		Scan     json.RawMessage `json:"scan"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	scan, err := decodeComplianceScanParams([]byte(p.Scan))
	if err != nil {
		return nil, err
	}
	req := compliance.RecheckRequest{TenantID: p.TenantID, Action: p.Action, Target: p.Target, Scan: scan}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	return b.Compliance.Recheck(ctx, req)
}

func (s *Service) complianceApprove(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Compliance == nil {
		return nil, errNoCompliance
	}
	var p compliance.ApprovalRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Compliance.Approve(ctx, p)
}

// --- evidence.* ---

func (s *Service) evidencePublish(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Evidence == nil {
		return nil, errNoEvidence
	}
	var p struct {
		TenantID       string   `json:"tenant_id"`
		ContentB64     string   `json:"content_b64"`
		ExpectedSHA256 string   `json:"expected_sha256"`
		HoldRefs       []string `json:"hold_refs"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	raw, err := base64.StdEncoding.DecodeString(p.ContentB64)
	if err != nil {
		return nil, invalidParam("content_b64: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Evidence.Publish(ctx, evidence.EvidenceInput{
		TenantID: p.TenantID, ExpectedSHA256: p.ExpectedSHA256,
		Length: int64(len(raw)), Content: bytes.NewReader(raw), HoldRefs: p.HoldRefs,
	})
}

func (s *Service) evidenceRecover(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Evidence == nil {
		return nil, errNoEvidence
	}
	var p struct {
		Now string `json:"now"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if p.Now != "" {
		parsed, err := time.Parse(time.RFC3339, p.Now)
		if err != nil {
			return nil, invalidParam("now: %v", err)
		}
		now = parsed
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	return b.Evidence.Recover(ctx, now)
}

// --- ownership.* ---

func (s *Service) ownershipIssue(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.IssueRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ownership.Issue(ctx, p)
}

func (s *Service) ownershipRenew(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.RenewRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ownership.Renew(ctx, p)
}

func (s *Service) ownershipRevoke(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.RevokeRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.Revoke(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"revoked": true}, nil
}

func (s *Service) ownershipQuarantine(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.QuarantineRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.Quarantine(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"quarantined": true}, nil
}

func (s *Service) ownershipReset(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.ResetRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.Reset(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"reset": true}, nil
}

func (s *Service) ownershipBeginDrain(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.DrainRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.BeginDrain(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"draining": true}, nil
}

func (s *Service) ownershipAuthorize(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.AuthorizeRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.Authorize(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"authorized": true}, nil
}

func (s *Service) ownershipGet(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p struct {
		TenantID     string `json:"tenant_id"`
		ResourceType string `json:"resource_type"`
		ResourceKey  string `json:"resource_key"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ownership.Get(ctx, p.TenantID, p.ResourceType, p.ResourceKey)
}

func (s *Service) ownershipCutoverStep(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p struct {
		Request ownership.CutoverRequest `json:"request"`
		Step    string                   `json:"step"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.RecordStep(ctx, p.Request, p.Step); err != nil {
		return nil, err
	}
	return map[string]bool{"recorded": true}, nil
}

func (s *Service) ownershipCutoverComplete(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.CutoverRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ownership.CompleteCutover(ctx, p)
}

func (s *Service) ownershipCutoverCompare(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p struct {
		Request  ownership.CutoverRequest `json:"request"`
		Snapshot ownership.Snapshot       `json:"snapshot"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.CompareShadow(ctx, p.Request, p.Snapshot); err != nil {
		return nil, err
	}
	return map[string]bool{"matched": true}, nil
}

func (s *Service) ownershipRollback(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ownership == nil {
		return nil, errNoOwnership
	}
	var p ownership.RollbackRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ownership.Rollback(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"rolled_back": true}, nil
}

// --- ledger.* ---

func (s *Service) ledgerEnsurePool(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p struct {
		Pool ledger.PoolRef `json:"pool"`
		Now  string         `json:"now"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	now, err := nowParam(p.Now)
	if err != nil {
		return nil, invalidParam("now: %v", err)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ledger.EnsurePool(ctx, p.Pool, now); err != nil {
		return nil, err
	}
	return map[string]bool{"ensured": true}, nil
}

func (s *Service) ledgerReserve(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p struct {
		ledger.ReserveRequest
		Legs []ledger.ReservationLeg `json:"legs"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Now.IsZero() {
		p.Now = time.Now().UTC()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ledger.Reserve(ctx, p.Legs, p.ReserveRequest)
}

func (s *Service) ledgerAvailable(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p struct {
		TenantID string         `json:"tenant_id"`
		Pool     ledger.PoolRef `json:"pool"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	avail, err := b.Ledger.Available(ctx, p.TenantID, p.Pool)
	if err != nil {
		return nil, err
	}
	return map[string]int64{"available_usd_minor": avail}, nil
}

func (s *Service) ledgerSettle(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p ledger.Settlement
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ledger.Settle(ctx, p)
}

func (s *Service) ledgerRelease(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p ledger.ReleaseRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ledger.Release(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"released": true}, nil
}

func (s *Service) ledgerFXRecord(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p ledger.FXSnapshot
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ledger.RecordFX(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"recorded": true}, nil
}

func (s *Service) ledgerFXResolve(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p ledger.FXRequest
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return b.Ledger.ResolveFX(ctx, p)
}

func (s *Service) ledgerPaymentFact(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Ledger == nil {
		return nil, errNoLedger
	}
	var p ledger.ExternalFact
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Ledger.RecordExternalFact(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"recorded": true}, nil
}

// --- pilot.* / business.report ---

func (s *Service) pilotImport(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Pilot == nil {
		return nil, errNoPilot
	}
	var p struct {
		TenantID string   `json:"tenant_id"`
		Lines    []string `json:"lines"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.TenantID == "" {
		return nil, invalidParam("pilot.import: tenant_id is required")
	}
	if len(p.Lines) == 0 {
		return nil, invalidParam("pilot.import: lines is required")
	}
	body := strings.Join(p.Lines, "\n") + "\n"
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Pilot.Import(ctx, p.TenantID, strings.NewReader(body))
}

func (s *Service) pilotLabor(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Pilot == nil {
		return nil, errNoPilot
	}
	var p pilot.LaborFact
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := b.Pilot.RecordLabor(ctx, p); err != nil {
		return nil, err
	}
	return map[string]bool{"recorded": true}, nil
}

func (s *Service) businessReport(params json.RawMessage) (any, error) {
	b := s.backends
	if b.Business == nil {
		return nil, errNoBusiness
	}
	var p report.ReportQuery
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return b.Business.Business(ctx, p)
}
