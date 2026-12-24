// Package rpc serves the M0 control-plane API over a Unix domain socket:
// newline-delimited JSON-RPC 2.0, one message per line, matching the
// fusion-console internal/harness client framing (delimiter '\n', request
// {id, method, params}, response {jsonrpc, id, result?/error?}).
//
// The transport is deliberately minimal: requests are processed serially per
// connection, one connection at a time (M0 single-process), every dispatch is
// logged with method + latency, and any handler failure surfaces as a typed
// JSON-RPC error - never a panic leaking to the wire. The id is echoed back
// verbatim as raw JSON, so int and string ids both round-trip.
package rpc

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/dispatch"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/gates"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/outbound"
	"github.com/dahai80/factory-ai/internal/report"
	"github.com/dahai80/factory-ai/internal/retro"
	"github.com/dahai80/factory-ai/internal/sm"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// JSON-RPC 2.0 error codes used by this server (controller ruling).
const (
	codeParse        = -32700
	codeMethodNF     = -32601
	codeInvalidParam = -32602
	codeInternal     = -32603
	codeServer       = -32000
)

// jsonrpcVersion is echoed in every response envelope.
const jsonrpcVersion = "2.0"

// helloName and helloVersion are the rpc.hello binding values (console skew
// guard, spec section 15): the console refuses business routes until they
// match. These two values are controller-binding.
const (
	helloName    = "factory-ai"
	helloVersion = "0.1.0"
)

// rpcError is the typed handler error: handlers return *rpcError for
// predefined protocol conditions and plain errors for business-rule
// failures, which the dispatcher maps onto the server error range.
type rpcError struct {
	code int
	msg  string
}

func (e *rpcError) Error() string { return fmt.Sprintf("rpc: %d: %s", e.code, e.msg) }

// errReadiness, errNoDispatch, errNoOutbound, and errNoReport are the
// pinned -32000 fail-closed errors for backends that are not wired yet.
var (
	errReadiness  = &rpcError{codeServer, "readiness not initialized"}
	errNoDispatch = &rpcError{codeServer, "dispatch service not initialized"}
	errNoOutbound = &rpcError{codeServer, "outbound service not initialized"}
	errNoReport   = &rpcError{codeServer, "report service not initialized"}
	errNoRetro    = &rpcError{codeServer, "retro service not initialized"}
	errNoPlatform = &rpcError{codeServer, "platform connector not initialized"}
)

// invalidParam builds a -32602 error for malformed or unknown params.
func invalidParam(format string, args ...any) *rpcError {
	return &rpcError{codeInvalidParam, fmt.Sprintf(format, args...)}
}

// ReadinessAPI is the minimal readiness surface the rpc layer dispatches
// readiness.status / readiness.probe against. T10 supplies the real service;
// until SetReadiness is called both methods fail closed.
type ReadinessAPI interface {
	Status() any
	Probe(name string) (any, error)
}

// Service is the UDS JSON-RPC server. It holds every M0 dependency: the
// store, event log, artifact tree, config, gate evaluator, state machine,
// approvals service, lead intake service, and the two filesystem roots the
// project.create handler needs. Constructor parameter order (controller
// ruling 4):
//
//	New(st, evlog, tr, cfg, ev, smm, apr, leads, projectsRoot, templateRoot)
//
// projectsRoot is the directory scanned for existing ai-XXXX project dirs and
// where new ones are created; templateRoot is the ai-template/ directory the
// docs skeleton is copied from (static template, copied verbatim).
type Service struct {
	st           *store.Store
	evlog        *events.Log
	tr           *tree.Tree
	cfg          *config.Config
	ev           *gates.Evaluator
	sm           *sm.Machine
	apr          *approvals.Service
	leads        *lead.Service
	projectsRoot string
	templateRoot string
	configRoot   string
	readiness    ReadinessAPI
	disp         *dispatch.Service
	ob           *outbound.Service
	rep          *report.Service
	ret          *retro.Service
	platformFn   func() (string, string)
	mail         MailboxClient
	obReconfig   func() error
	backends     CommercialBackends
	methods      map[string]func(json.RawMessage) (any, error)
}

// New returns an rpc Service wired with every M0 dependency and the method
// dispatch map. Parameter order is documented on the Service type.
func New(
	st *store.Store,
	evlog *events.Log,
	tr *tree.Tree,
	cfg *config.Config,
	ev *gates.Evaluator,
	smm *sm.Machine,
	apr *approvals.Service,
	leads *lead.Service,
	projectsRoot string,
	templateRoot string,
) *Service {
	s := &Service{
		st: st, evlog: evlog, tr: tr, cfg: cfg, ev: ev, sm: smm, apr: apr,
		leads: leads, projectsRoot: projectsRoot, templateRoot: templateRoot,
	}
	s.methods = map[string]func(json.RawMessage) (any, error){
		"rpc.hello":                      s.hello,
		"lead.create":                    s.leadCreate,
		"lead.list":                      s.leadList,
		"lead.get":                       s.leadGet,
		"project.create":                 s.projectCreate,
		"project.list":                   s.projectList,
		"project.get":                    s.projectGet,
		"project.finance_summary":        s.financeSummary,
		"project.transition":             s.projectTransition,
		"project.resume":                 s.projectResume,
		"approval.request":               s.approvalRequest,
		"approval.decide":                s.approvalDecide,
		"approval.list":                  s.approvalList,
		"review.submit":                  s.reviewSubmit,
		"readiness.status":               s.readinessStatus,
		"readiness.probe":                s.readinessProbe,
		"config.get":                     s.configGet,
		"config.validate":                s.configValidate,
		"audit.query":                    s.auditQuery,
		"costs.report":                   s.costsReport,
		"run.dispatch":                   s.runDispatch,
		"run.list":                       s.runList,
		"outbound.send":                  s.outboundSend,
		"outbound.accept":                s.outboundAccept,
		"outbound.transmit":              s.outboundTransmit,
		"outbound.list":                  s.outboundList,
		"report.list":                    s.reportList,
		"report.get":                     s.reportGet,
		"retro.get":                      s.retroGet,
		"platform.status":                s.platformStatus,
		"source.browse":                  s.sourceBrowse,
		"source.ingest":                  s.sourceIngest,
		"source.feedback":                s.sourceFeedback,
		"source.rules.propose":           s.sourceRulesPropose,
		"source.rules.apply":             s.sourceRulesApply,
		"outbound.config.get":            s.outboundConfigGet,
		"outbound.config.update":         s.outboundConfigUpdate,
		"team.get":                       s.teamGet,
		"policy.publish":                 s.policyPublish,
		"policy.authorize":               s.policyAuthorize,
		"policy.purge":                   s.policyPurge,
		"commercial.bid":                 s.commercialBid,
		"commercial.delivery":            s.commercialDelivery,
		"commercial.external_action":     s.commercialExternalAction,
		"commercial.transition":          s.commercialTransition,
		"commercial.freeze":              s.commercialFreeze,
		"commercial.register_production": s.commercialRegisterProduction,
		"production.start":               s.productionStart,
		"production.lookup":              s.productionLookup,
		"production.cancel":              s.productionCancel,
		"production.capability":          s.productionCapability,
		"operation.reserve":              s.operationReserve,
		"operation.get":                  s.operationGet,
		"operation.preflight":            s.operationPreflight,
		"operation.begin_dispatch":       s.operationBeginDispatch,
		"operation.mark_dispatch_lost":   s.operationMarkDispatchLost,
		"operation.record_preview":       s.operationRecordPreview,
		"operation.abandon_preview":      s.operationAbandonPreview,
		"operation.begin_manual_handoff": s.operationBeginManualHandoff,
		"operation.reconcile":            s.operationReconcile,
		"operation.expire_reviews":       s.operationExpireReviews,
		"compliance.scan":                s.complianceScan,
		"compliance.approve":             s.complianceApprove,
		"compliance.recheck":             s.complianceRecheck,
		"evidence.publish":               s.evidencePublish,
		"evidence.recover":               s.evidenceRecover,
		"ownership.issue":                s.ownershipIssue,
		"ownership.renew":                s.ownershipRenew,
		"ownership.revoke":               s.ownershipRevoke,
		"ownership.quarantine":           s.ownershipQuarantine,
		"ownership.reset":                s.ownershipReset,
		"ownership.begin_drain":          s.ownershipBeginDrain,
		"ownership.authorize":            s.ownershipAuthorize,
		"ownership.get":                  s.ownershipGet,
		"ownership.cutover_step":         s.ownershipCutoverStep,
		"ownership.cutover_complete":     s.ownershipCutoverComplete,
		"ownership.cutover_compare":      s.ownershipCutoverCompare,
		"ownership.rollback":             s.ownershipRollback,
		"ledger.ensure_pool":             s.ledgerEnsurePool,
		"ledger.reserve":                 s.ledgerReserve,
		"ledger.available":               s.ledgerAvailable,
		"ledger.settle":                  s.ledgerSettle,
		"ledger.release":                 s.ledgerRelease,
		"ledger.fx_record":               s.ledgerFXRecord,
		"ledger.fx_resolve":              s.ledgerFXResolve,
		"ledger.payment_fact":            s.ledgerPaymentFact,
		"pilot.import":                   s.pilotImport,
		"pilot.labor":                    s.pilotLabor,
		"business.report":                s.businessReport,
		"team.update":                    s.teamUpdate,
		"team.sync":                      s.teamSync,
	}
	log.Printf("rpc: service ready methods=%d projects_root=%s template_root=%s", len(s.methods), projectsRoot, templateRoot)
	return s
}

// SetReadiness registers the readiness backend (T10 wires the real one). Safe
// to call before Serve; readiness.status/probe fail closed until it is set.
func (s *Service) SetReadiness(r ReadinessAPI) {
	s.readiness = r
	log.Printf("rpc: readiness backend registered")
}

// SetConfigRoot registers the deployed config root (the dir holding
// sources/*.yaml) so source.rules.apply can write rules back. Safe to call
// before Serve; source.rules.apply fails closed until it is set.
func (s *Service) SetConfigRoot(dir string) {
	s.configRoot = dir
	log.Printf("rpc: config root registered dir=%s", dir)
}

// SetDispatch registers the M1 dispatch backend. Safe to call before Serve;
// run.dispatch/run.list fail closed until it is set.
func (s *Service) SetDispatch(d *dispatch.Service) {
	s.disp = d
	log.Printf("rpc: dispatch backend registered")
}

// SetOutboundReconfig registers the hook outbound.config.update calls after
// a successful outbound.yaml rename: it re-resolves the file and re-applies
// the sidecar SetSendConfig so the new SMTP account reaches the live
// transmit path without a daemon restart. main.go wires the sidecar
// closure; nil (no sidecar wired) means update only logs the skip.
func (s *Service) SetOutboundReconfig(fn func() error) {
	s.obReconfig = fn
	log.Printf("rpc: outbound reconfig hook registered")
}

// SetPlatformStatus registers the platform connector accessor (M2 task 9):
// the connector Poller's (state, detail) pair. Safe to call before Serve;
// platform.status fails closed until it is set.
func (s *Service) SetPlatformStatus(fn func() (string, string)) {
	s.platformFn = fn
	log.Printf("rpc: platform status backend registered")
}

// platformStatus surfaces the platform connector health (disabled |
// degraded | ok plus the human detail) so the console pipeline page can
// show the dormant/active state without reading logs.
func (s *Service) platformStatus(params json.RawMessage) (any, error) {
	if s.platformFn == nil {
		return nil, errNoPlatform
	}
	state, detail := s.platformFn()
	return map[string]any{"status": state, "detail": detail}, nil
}

// Listen opens the UDS listener at <dir>/factory-ai.sock. A stale socket file
// from a previous run is removed first (unix listeners refuse an existing
// path); the data directory is created when missing. Close the returned
// listener (and remove the socket path) when Serve returns.
func Listen(dir string) (net.Listener, error) {
	if dir == "" {
		return nil, fmt.Errorf("rpc: listen dir must not be empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("rpc: create data dir %s: %w", dir, err)
	}
	sock := filepath.Join(dir, "factory-ai.sock")
	if _, err := os.Lstat(sock); err == nil {
		if err := os.Remove(sock); err != nil {
			return nil, fmt.Errorf("rpc: remove stale socket %s: %w", sock, err)
		}
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		return nil, fmt.Errorf("rpc: listen %s: %w", sock, err)
	}
	log.Printf("rpc: listening on %s", sock)
	return ln, nil
}

// Serve runs the blocking accept loop. One connection is handled at a time
// (M0 single-process); the loop returns only when the listener is closed.
func (s *Service) Serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				log.Printf("rpc: listener closed, serve loop exits")
				return nil
			}
			wrapped := fmt.Errorf("rpc: accept: %w", err)
			log.Printf("rpc: accept failed: %v", wrapped)
			return wrapped
		}
		log.Printf("rpc: connection accepted remote=%s", conn.RemoteAddr())
		s.handleConn(conn)
	}
}

// handleConn processes one connection serially: read one JSON-RPC request per
// line, dispatch, write one response line back. An empty line is skipped; a
// malformed line gets a parse error response with a null id; a handler panic
// is recovered into a -32603 response so the connection survives.
func (s *Service) handleConn(conn net.Conn) {
	defer func() {
		if err := conn.Close(); err != nil {
			log.Printf("rpc: close connection: %v", err)
		}
	}()
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("rpc: read connection: %v", err)
			}
			return
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		resp := s.processLine([]byte(trimmed))
		if resp == nil {
			continue
		}
		out, merr := json.Marshal(resp)
		if merr != nil {
			log.Printf("rpc: marshal response: %v", merr)
			return
		}
		if _, werr := writer.Write(out); werr != nil {
			log.Printf("rpc: write response: %v", werr)
			return
		}
		if _, werr := writer.WriteString("\n"); werr != nil {
			log.Printf("rpc: write newline: %v", werr)
			return
		}
		if ferr := writer.Flush(); ferr != nil {
			log.Printf("rpc: flush response: %v", ferr)
			return
		}
	}
}

// wireRequest is the inbound JSON-RPC 2.0 envelope. The id is kept as raw
// JSON so any JSON type round-trips untouched.
type wireRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// wireResponse is the outbound envelope. Result and Error are mutually
// exclusive per JSON-RPC 2.0.
type wireResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *wireError      `json:"error,omitempty"`
}

// wireError is the JSON-RPC 2.0 error object (numeric code + message).
type wireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// processLine decodes one request line and always returns the response
// envelope. There is no notification special-case: a request without an id
// is treated as a request and its response echoes a null id (the console
// harness client always sends an id, and empty lines are skipped by the
// connection loop before this runs).
func (s *Service) processLine(raw []byte) *wireResponse {
	var req wireRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		log.Printf("rpc: parse error: %v", err)
		return &wireResponse{JSONRPC: jsonrpcVersion, ID: json.RawMessage("null"),
			Error: &wireError{codeParse, "parse error: invalid JSON"}}
	}
	if req.Method == "" {
		return s.errorResponse(req.ID, invalidParam("method must not be empty"))
	}
	start := time.Now()
	result, err := s.dispatch(req.Method, req.Params)
	latency := time.Since(start)
	if err != nil {
		log.Printf("rpc: %s error latency=%s: %v", req.Method, latency, err)
		return s.errorResponse(req.ID, err)
	}
	log.Printf("rpc: %s ok latency=%s", req.Method, latency)
	return &wireResponse{JSONRPC: jsonrpcVersion, ID: req.ID, Result: result}
}

// dispatch routes one method through the map. Unknown methods fail closed
// with -32601; handler errors map to their typed code or the server range.
func (s *Service) dispatch(method string, params json.RawMessage) (result any, err error) {
	fn, ok := s.methods[method]
	if !ok {
		return nil, &rpcError{codeMethodNF, fmt.Sprintf("method %q not found", method)}
	}
	defer func() {
		if r := recover(); r != nil {
			log.Printf("rpc: handler %s panicked: %v", method, r)
			result, err = nil, &rpcError{codeInternal, fmt.Sprintf("internal error: %v", r)}
		}
	}()
	return fn(params)
}

// errorResponse maps a handler error onto the wire error object: typed
// *rpcError keeps its code, any other error lands in the server range
// (-32000) with its message intact.
func (s *Service) errorResponse(id json.RawMessage, err error) *wireResponse {
	var we *wireError
	var re *rpcError
	if errors.As(err, &re) {
		we = &wireError{re.code, re.msg}
	} else {
		we = &wireError{codeServer, err.Error()}
	}
	return &wireResponse{JSONRPC: jsonrpcVersion, ID: id, Error: we}
}

// decodeParams decodes params strictly: unknown fields fail closed as
// -32602 (controller ruling: unknown method/param is a JSON-RPC error).
func decodeParams(params json.RawMessage, v any) error {
	if len(params) == 0 {
		params = json.RawMessage("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(params))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return invalidParam("invalid params: %v", err)
	}
	return nil
}

// hello answers the console skew-guard handshake. The result shape
// {name: "factory-ai", version: "0.1.0"} is controller-binding.
func (s *Service) hello(_ json.RawMessage) (any, error) {
	return map[string]string{"name": helloName, "version": helloVersion}, nil
}

// SetOutbound registers the M1 outbound backend. Safe to call before Serve;
// outbound.send/outbound.accept fail closed until it is set.
func (s *Service) SetOutbound(o *outbound.Service) {
	s.ob = o
	log.Printf("rpc: outbound backend registered")
}

// outboundSend validates params and hands off to the outbound service.
// Business failures (unknown artifact, existing draft, inactive project)
// surface as plain errors, which the dispatcher maps onto -32000.
func (s *Service) outboundSend(params json.RawMessage) (any, error) {
	if s.ob == nil {
		return nil, errNoOutbound
	}
	var p struct {
		ProjectID  string `json:"project_id"`
		Channel    string `json:"channel"`
		PayloadRef string `json:"payload_ref"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" || p.Channel == "" || p.PayloadRef == "" {
		return nil, invalidParam("outbound.send: project_id, channel, payload_ref are all required")
	}
	return s.ob.Send(p.ProjectID, p.Channel, p.PayloadRef)
}

// outboundAccept validates params and hands off to the outbound service.
// The optional {id} names an explicit delivery rowid handle; without it the
// project's latest delivery row is accepted (M2 task 4).
func (s *Service) outboundAccept(params json.RawMessage) (any, error) {
	if s.ob == nil {
		return nil, errNoOutbound
	}
	var p struct {
		ProjectID string `json:"project_id"`
		ID        string `json:"id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ID != "" {
		return s.ob.AcceptByID(p.ID)
	}
	if p.ProjectID == "" {
		return nil, invalidParam("outbound.accept: project_id (or an explicit delivery id) is required")
	}
	return s.ob.Accept(p.ProjectID)
}

// outboundTransmit validates params and hands off to the outbound service.
// Draft-mode fallbacks are a normal result (sent=false), never an error;
// business failures (no delivery row, approval missing/hash drift, duplicate
// send) surface as plain errors mapped onto -32000.
func (s *Service) outboundTransmit(params json.RawMessage) (any, error) {
	if s.ob == nil {
		return nil, errNoOutbound
	}
	var p struct {
		ProjectID string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" {
		return nil, invalidParam("outbound.transmit: project_id must not be empty")
	}
	return s.ob.Transmit(p.ProjectID)
}

// outboundList returns delivery rows (optionally scoped to one project),
// newest first, with per-row sent/accepted/approved state for the console
// state snapshot.
func (s *Service) outboundList(params json.RawMessage) (any, error) {
	if s.ob == nil {
		return nil, errNoOutbound
	}
	var p struct {
		ProjectID string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	rows, err := s.ob.List(p.ProjectID)
	if err != nil {
		return nil, err
	}
	return map[string]any{"deliveries": rows, "count": len(rows)}, nil
}

// SetReport registers the M2 report backend. Safe to call before Serve;
// report.list/report.get fail closed until it is set.
func (s *Service) SetReport(r *report.Service) {
	s.rep = r
	log.Printf("rpc: report backend registered")
}

// reportList returns the report ledger rows (id, generated_at, sent_at),
// newest first. sent_at is "" while the self-send has not completed.
func (s *Service) reportList(params json.RawMessage) (any, error) {
	if s.rep == nil {
		return nil, errNoReport
	}
	rows, err := s.rep.List()
	if err != nil {
		return nil, err
	}
	return map[string]any{"reports": rows, "count": len(rows)}, nil
}

// reportGet returns one report row plus its stored markdown. Unknown ids and
// unreadable/escaping stored paths surface as plain errors mapped onto -32000.
func (s *Service) reportGet(params json.RawMessage) (any, error) {
	if s.rep == nil {
		return nil, errNoReport
	}
	var p struct {
		ID string `json:"id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, invalidParam("report.get: id must not be empty")
	}
	return s.rep.Get(p.ID)
}

// SetRetro registers the M3a retro backend. Safe to call before Serve;
// retro.get fails closed until it is set.
func (s *Service) SetRetro(r *retro.Service) {
	s.ret = r
	log.Printf("rpc: retro backend registered")
}

// retroGet returns one archived project's quote-vs-actual retro. Fail-closed:
// an unknown project, a non-archived project (only archived projects carry a
// retro — spec 6a.3), or a build failure surface as plain errors mapped onto
// the -32000 business code.
func (s *Service) retroGet(params json.RawMessage) (any, error) {
	if s.ret == nil {
		return nil, errNoRetro
	}
	var p struct {
		ProjectID string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" {
		return nil, invalidParam("retro.get: project_id must not be empty")
	}
	var status string
	err := s.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", p.ProjectID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("rpc: retro.get: project %s not found", p.ProjectID)
	}
	if err != nil {
		return nil, fmt.Errorf("rpc: retro.get: read project %s: %w", p.ProjectID, err)
	}
	if status != "archived" {
		return nil, fmt.Errorf("rpc: retro.get: no retro for project %s (status %q; only archived projects record a retro)", p.ProjectID, status)
	}
	r, err := s.ret.BuildForProject(p.ProjectID)
	if err != nil {
		return nil, err
	}
	return map[string]any{"retro": r}, nil
}

// runDispatch validates params and hands off to the dispatch service. The
// role is derived from pipeline.yaml inside the service — never trusted from
// the caller. Business failures surface as plain errors, which the dispatcher
// maps onto -32000.
func (s *Service) runDispatch(params json.RawMessage) (any, error) {
	if s.disp == nil {
		return nil, errNoDispatch
	}
	var p struct {
		ProjectID string `json:"project_id"`
		Stage     string `json:"stage"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" || p.Stage == "" {
		return nil, invalidParam("run.dispatch: project_id and stage are required")
	}
	return s.disp.Dispatch(p.ProjectID, p.Stage)
}

// runList returns run rows (optionally scoped to one project), newest first.
func (s *Service) runList(params json.RawMessage) (any, error) {
	if s.disp == nil {
		return nil, errNoDispatch
	}
	var p struct {
		ProjectID string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	rows, err := s.disp.List(p.ProjectID)
	if err != nil {
		return nil, err
	}
	return map[string]any{"runs": rows, "count": len(rows)}, nil
}

// leadCreate ingests one lead through the lead service. raw is the payload
// body as a string; attachments map filenames to string content.
func (s *Service) leadCreate(params json.RawMessage) (any, error) {
	var p struct {
		Source      string            `json:"source"`
		ExternalRef string            `json:"external_ref"`
		Title       string            `json:"title"`
		Raw         string            `json:"raw"`
		Attachments map[string]string `json:"attachments"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	atts := make(map[string][]byte, len(p.Attachments))
	for name, content := range p.Attachments {
		atts[name] = []byte(content)
	}
	row, created, err := s.leads.Create(p.Source, p.ExternalRef, p.Title, []byte(p.Raw), atts)
	if err != nil {
		return nil, err
	}
	log.Printf("rpc: lead.create id=%s created=%t", row.ID, created)
	return map[string]any{"id": row.ID, "created": created, "status": row.Status}, nil
}

// leadRow is the lead.list / lead.get wire shape (schema v1 columns).
type leadRow struct {
	ID          string `json:"id"`
	Source      string `json:"source"`
	ExternalRef string `json:"external_ref"`
	Title       string `json:"title"`
	Status      string `json:"status"`
	RawHash     string `json:"raw_hash"`
	CreatedAt   string `json:"created_at"`
	UpdatedAt   string `json:"updated_at"`
}

// selectLeadRows reads lead rows (optionally filtered by id) oldest first.
func (s *Service) selectLeadRows(id string) ([]leadRow, error) {
	q := "SELECT id, source, external_ref, COALESCE(title, ''), status, COALESCE(raw_hash, ''), created_at, updated_at FROM leads"
	var args []any
	if id != "" {
		q += " WHERE id = ?"
		args = append(args, id)
	}
	q += " ORDER BY rowid ASC"
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("rpc: select leads: %w", err)
	}
	defer rows.Close()
	out := []leadRow{}
	for rows.Next() {
		var r leadRow
		if err := rows.Scan(&r.ID, &r.Source, &r.ExternalRef, &r.Title, &r.Status, &r.RawHash, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, fmt.Errorf("rpc: scan lead row: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) leadList(_ json.RawMessage) (any, error) {
	return s.selectLeadRows("")
}

func (s *Service) leadGet(params json.RawMessage) (any, error) {
	var p struct {
		ID string `json:"id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, invalidParam("lead.get: id must not be empty")
	}
	rows, err := s.selectLeadRows(p.ID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("rpc: lead %s not found", p.ID)
	}
	return rows[0], nil
}

// projectRow is the project.list / project.get wire shape.
type projectRow struct {
	ID         string `json:"id"`
	LeadID     string `json:"lead_id"`
	Code       string `json:"code"`
	RepoURL    string `json:"repo_url"`
	Status     string `json:"status"`
	CreatedAt  string `json:"created_at"`
	ArchivedAt string `json:"archived_at,omitempty"`
}

// selectProjectRows reads project rows (optionally filtered by id), oldest
// first. Nullable columns surface as empty strings.
func (s *Service) selectProjectRows(id string) ([]projectRow, error) {
	q := "SELECT id, lead_id, code, COALESCE(repo_url, ''), status, created_at, COALESCE(archived_at, '') FROM projects"
	var args []any
	if id != "" {
		q += " WHERE id = ?"
		args = append(args, id)
	}
	q += " ORDER BY rowid ASC"
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("rpc: select projects: %w", err)
	}
	defer rows.Close()
	out := []projectRow{}
	for rows.Next() {
		var r projectRow
		if err := rows.Scan(&r.ID, &r.LeadID, &r.Code, &r.RepoURL, &r.Status, &r.CreatedAt, &r.ArchivedAt); err != nil {
			return nil, fmt.Errorf("rpc: scan project row: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) projectList(_ json.RawMessage) (any, error) {
	return s.selectProjectRows("")
}

func (s *Service) projectGet(params json.RawMessage) (any, error) {
	var p struct {
		ID string `json:"id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, invalidParam("project.get: id must not be empty")
	}
	rows, err := s.selectProjectRows(p.ID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("rpc: project %s not found", p.ID)
	}
	return rows[0], nil
}

// projectCreate inserts one project for an existing lead: allocate the next
// ai-XXXX code by scanning projectsRoot, then run insert + event + scaffold
// inside one failure envelope — begin tx, insert the projects row (status
// active), append project.created in the same tx, scaffold the docs skeleton
// from templateRoot (static template, copied verbatim, fail-closed when
// missing), THEN commit. Any failure rolls the row back and removes the
// scaffolded dir (best-effort, only when this call created it), so no
// ai-XXXX orphan without a DB row survives and the next code allocation does
// not advance past it. Fail-closed on unknown lead, template missing, or
// code exhaustion (ai-9999).
func (s *Service) projectCreate(params json.RawMessage) (any, error) {
	var p struct {
		LeadID string `json:"lead_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.LeadID == "" {
		return nil, invalidParam("project.create: lead_id must not be empty")
	}
	existing, err := s.selectLeadRows(p.LeadID)
	if err != nil {
		return nil, err
	}
	if len(existing) == 0 {
		return nil, fmt.Errorf("rpc: lead %s not found (project.create fails closed on unknown lead)", p.LeadID)
	}
	code, err := s.nextProjectCode()
	if err != nil {
		return nil, err
	}
	projectID, err := newProjectID()
	if err != nil {
		return nil, err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return nil, fmt.Errorf("rpc: begin transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO projects (id, lead_id, code, repo_url, status, created_at, archived_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, NULL)",
		projectID, p.LeadID, code, "", "active", ts,
	); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("rpc: insert project %s: %w", projectID, err)
	}
	if _, err := s.evlog.Append(tx, ts, eventProjectCreated, entityProject, projectID, map[string]any{
		"lead_id": p.LeadID,
		"code":    code,
	}); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("rpc: append %s event: %w", eventProjectCreated, err)
	}
	target := filepath.Join(s.projectsRoot, code)
	_, statErr := os.Lstat(target)
	dirPreExisted := statErr == nil
	if err := s.scaffoldDocs(code); err != nil {
		_ = tx.Rollback()
		s.removeScaffoldDir(code, dirPreExisted)
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		s.removeScaffoldDir(code, dirPreExisted)
		return nil, fmt.Errorf("rpc: commit project create: %w", err)
	}
	log.Printf("rpc: project.create id=%s lead=%s code=%s", projectID, p.LeadID, code)
	return map[string]any{"id": projectID, "lead_id": p.LeadID, "code": code, "status": "active"}, nil
}

// removeScaffoldDir is the best-effort orphan cleanup behind project.create:
// on a failed create it removes the ai-XXXX dir this call scaffolded so the
// projectsRoot scan does not advance past an orphan. A dir that pre-existed
// is left untouched (this call did not create it) and the leftover logged.
func (s *Service) removeScaffoldDir(code string, preExisted bool) {
	target := filepath.Join(s.projectsRoot, code)
	if preExisted {
		log.Printf("rpc: scaffold dir %s pre-existed, left in place after failed create", target)
		return
	}
	if err := os.RemoveAll(target); err != nil {
		log.Printf("rpc: remove scaffold dir %s after failed create: %v", target, err)
		return
	}
	log.Printf("rpc: removed scaffold dir %s after failed create", target)
}

// project code and id vocabulary for the project.create handler.
const (
	projectStatusActive = "active"
	entityProject       = "project"
	eventProjectCreated = "project.created"
	codePrefix          = "ai-"
	codeDigits          = 4
	codePattern         = `^ai-\d{4}$`
)

// nextProjectCode scans projectsRoot for existing ai-XXXX directories and
// returns the next free code: max + 1 formatted %04d. Fail-closed when the
// numeric space is exhausted (ai-9999 taken).
func (s *Service) nextProjectCode() (string, error) {
	if err := os.MkdirAll(s.projectsRoot, 0o755); err != nil {
		return "", fmt.Errorf("rpc: create projects root %s: %w", s.projectsRoot, err)
	}
	entries, err := os.ReadDir(s.projectsRoot)
	if err != nil {
		return "", fmt.Errorf("rpc: scan projects root %s: %w", s.projectsRoot, err)
	}
	re := regexp.MustCompile(codePattern)
	max := 0
	for _, e := range entries {
		if !e.IsDir() || !re.MatchString(e.Name()) {
			continue
		}
		n, err := strconv.Atoi(e.Name()[len(codePrefix):])
		if err != nil {
			continue
		}
		if n > max {
			max = n
		}
	}
	if max >= 9999 {
		return "", fmt.Errorf("rpc: project code space exhausted (ai-9999 taken)")
	}
	code := fmt.Sprintf("%s%04d", codePrefix, max+1)
	log.Printf("rpc: allocated project code %s (max existing %d)", code, max)
	return code, nil
}

// scaffoldDocs copies the static template from templateRoot into
// projectsRoot/<code>/ preserving the template's relative layout (docs/,
// deploy/, ...). Fail-closed when the template directory is missing; an
// existing target file is an error, never a silent overwrite.
func (s *Service) scaffoldDocs(code string) error {
	target := filepath.Join(s.projectsRoot, code)
	entries, err := os.ReadDir(s.templateRoot)
	if err != nil {
		return fmt.Errorf("rpc: read template dir %s (ai-template missing?): %w", s.templateRoot, err)
	}
	if len(entries) == 0 {
		return fmt.Errorf("rpc: template dir %s is empty (fail-closed)", s.templateRoot)
	}
	for _, e := range entries {
		src := filepath.Join(s.templateRoot, e.Name())
		dst := filepath.Join(target, e.Name())
		if err := copyPath(src, dst); err != nil {
			return err
		}
	}
	log.Printf("rpc: scaffolded project dir %s from template %s", target, s.templateRoot)
	return nil
}

// copyPath copies one file or directory tree from src to dst. Directories
// recurse; files are created exclusively (O_EXCL) so an existing file is a
// visible error, never a silent replacement.
func copyPath(src, dst string) error {
	info, err := os.Lstat(src)
	if err != nil {
		return fmt.Errorf("rpc: stat template entry %s: %w", src, err)
	}
	if info.IsDir() {
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return fmt.Errorf("rpc: create scaffold dir %s: %w", dst, err)
		}
		children, err := os.ReadDir(src)
		if err != nil {
			return fmt.Errorf("rpc: read template dir %s: %w", src, err)
		}
		for _, c := range children {
			if err := copyPath(filepath.Join(src, c.Name()), filepath.Join(dst, c.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("rpc: read template file %s: %w", src, err)
	}
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("rpc: create scaffold file %s: %w", dst, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("rpc: write scaffold file %s: %w", dst, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(dst)
		return fmt.Errorf("rpc: close scaffold file %s: %w", dst, err)
	}
	return nil
}

// newProjectID generates the application-side project id: proj- plus hex
// entropy (schema comment: ids are set by application code).
func newProjectID() (string, error) {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("rpc: generate project id: %w", err)
	}
	return "proj-" + hex.EncodeToString(buf), nil
}

// reviewSubmit records one review verdict: reviewer model family resolved
// from team.yaml by reviewer name, independence check against the producer
// role family of the stage, review_results row + review.submitted event in
// one transaction. An independence violation is an error with NO row written
// and one review.rejected event carrying the reason (controller ruling 3).
func (s *Service) reviewSubmit(params json.RawMessage) (any, error) {
	var p struct {
		ProjectID string `json:"project_id"`
		Stage     string `json:"stage"`
		Artifact  string `json:"artifact"`
		Verdict   string `json:"verdict"`
		Reviewer  string `json:"reviewer"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" || p.Stage == "" || p.Artifact == "" || p.Verdict == "" || p.Reviewer == "" {
		return nil, invalidParam("review.submit: project_id, stage, artifact, verdict, reviewer are all required")
	}
	// Self-approval block (M2): the producing member of a dispatched artifact
	// never reviews their own work. Runs before the family check — reviewer ==
	// producer implies the same family, which would mask the specific reason.
	producer, dispatched, err := s.artifactProducer(p.ProjectID, p.Stage, p.Artifact)
	if err != nil {
		return nil, err
	}
	if dispatched && producer == p.Reviewer {
		err := fmt.Errorf("review: self-approval blocked (reviewer %s produced this artifact)", p.Reviewer)
		log.Printf("rpc: review rejected project=%s stage=%s reviewer=%s: %v", p.ProjectID, p.Stage, p.Reviewer, err)
		if _, evErr := s.evlog.Append(nil, time.Now().UTC().Format(time.RFC3339),
			eventReviewRejected, entityProject, p.ProjectID, map[string]any{
				"stage": p.Stage, "artifact": p.Artifact, "reviewer": p.Reviewer,
				"reason": err.Error(),
			}); evErr != nil {
			log.Printf("rpc: append %s event failed: %v", eventReviewRejected, evErr)
		}
		return nil, err
	}
	reviewerFamily, err := s.workerFamily(p.Reviewer)
	if err != nil {
		return nil, err
	}
	producerFamily, err := s.producerFamily(p.Stage)
	if err != nil {
		return nil, err
	}
	if reviewerFamily == producerFamily {
		err := fmt.Errorf("review.submit: independence violation: reviewer %s (family %s) matches producer family of stage %s",
			p.Reviewer, reviewerFamily, p.Stage)
		log.Printf("rpc: review rejected project=%s stage=%s reviewer=%s: %v", p.ProjectID, p.Stage, p.Reviewer, err)
		if _, evErr := s.evlog.Append(nil, time.Now().UTC().Format(time.RFC3339),
			eventReviewRejected, entityProject, p.ProjectID, map[string]any{
				"stage": p.Stage, "artifact": p.Artifact, "reviewer": p.Reviewer,
				"reason": err.Error(),
			}); evErr != nil {
			log.Printf("rpc: append %s event failed: %v", eventReviewRejected, evErr)
		}
		return nil, err
	}
	reviewID, err := newRefID("rev-")
	if err != nil {
		return nil, err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	// Hash binding: reviewed_hash is the sha256 of the artifact as it exists
	// on disk at submit time (tree.HashFile). A missing/unresolvable file
	// stays NULL with no error — the review row is honest about what it saw.
	var reviewedHash any
	if sha := s.reviewedHash(p.ProjectID, p.Artifact); sha != "" {
		reviewedHash = sha
	}
	tx, err := s.st.DB().Begin()
	if err != nil {
		return nil, fmt.Errorf("rpc: begin transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO review_results (id, project_id, stage, artifact, verdict, reviewer_model_family, reviewed_hash) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?)",
		reviewID, p.ProjectID, p.Stage, p.Artifact, p.Verdict, reviewerFamily, reviewedHash,
	); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("rpc: insert review_results project=%s stage=%s: %w", p.ProjectID, p.Stage, err)
	}
	if _, err := s.evlog.Append(tx, ts, eventReviewSubmitted, entityProject, p.ProjectID, map[string]any{
		"stage": p.Stage, "artifact": p.Artifact, "verdict": p.Verdict,
		"reviewer": p.Reviewer, "reviewer_model_family": reviewerFamily,
	}); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("rpc: append %s event: %w", eventReviewSubmitted, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("rpc: commit review submit: %w", err)
	}
	log.Printf("rpc: review.submit id=%s project=%s stage=%s reviewer=%s family=%s verdict=%s",
		reviewID, p.ProjectID, p.Stage, p.Reviewer, reviewerFamily, p.Verdict)
	return map[string]any{"id": reviewID, "project_id": p.ProjectID, "reviewer_model_family": reviewerFamily}, nil
}

// review event vocabulary shared by the reviewSubmit handler.
const (
	eventReviewSubmitted = "review.submitted"
	eventReviewRejected  = "review.rejected"
)

// reviewedHash resolves one reviewed artifact on disk under the project tree
// (<projectsRoot>/<code>/docs/<artifact>) and returns its sha256 via
// tree.HashFile. An artifact name without the .md suffix gets it appended; a
// name that already carries it resolves as-is. Any unresolvable case —
// unsafe name, unknown project, missing or unreadable file — yields "" (the
// caller stores NULL) and is logged, never an error.
func (s *Service) reviewedHash(projectID, artifact string) string {
	if artifact == "" || strings.Contains(artifact, "/") || strings.Contains(artifact, "..") {
		log.Printf("rpc: review artifact %q not resolvable, reviewed_hash stays NULL", artifact)
		return ""
	}
	var code string
	if err := s.st.DB().QueryRow("SELECT code FROM projects WHERE id = ?", projectID).Scan(&code); err != nil {
		log.Printf("rpc: read project code for %s failed, reviewed_hash stays NULL: %v", projectID, err)
		return ""
	}
	name := artifact
	if !strings.HasSuffix(name, ".md") {
		name += ".md"
	}
	abs, err := filepath.Abs(filepath.Join(s.projectsRoot, code, "docs", name))
	if err != nil {
		log.Printf("rpc: resolve review artifact path %s/%s failed, reviewed_hash stays NULL: %v", code, name, err)
		return ""
	}
	sha, _, err := s.tr.HashFile(abs)
	if err != nil {
		log.Printf("rpc: review artifact %s not on disk, reviewed_hash stays NULL: %v", abs, err)
		return ""
	}
	return sha
}

// artifactProducer resolves the producing member of one artifact from its
// dispatched provenance. Dispatch writes the team.yaml worker name into
// runs.role, and the run's write-back is what records the artifacts row as
// <code>/docs/<name>, so the producing member of the current artifact content
// is the role of the stage's most recent run. Returns dispatched=false when
// no artifacts row exists for (project, stage, name) — a manual/M0-era
// artifact carries no dispatched provenance and the self-approval block is
// inert for it. A dispatched-shape artifacts row without any runs row is a
// broken ledger and fails closed (defensive, never a silent bypass).
func (s *Service) artifactProducer(projectID, stage, artifact string) (string, bool, error) {
	if artifact == "" || strings.Contains(artifact, "/") || strings.Contains(artifact, "..") {
		return "", false, nil
	}
	var code string
	if err := s.st.DB().QueryRow("SELECT code FROM projects WHERE id = ?", projectID).Scan(&code); err != nil {
		return "", false, fmt.Errorf("review.submit: read project %s: %w", projectID, err)
	}
	name := artifact
	if !strings.HasSuffix(name, ".md") {
		name += ".md"
	}
	var rows int
	if err := s.st.DB().QueryRow(
		"SELECT COUNT(*) FROM artifacts WHERE project_id = ? AND stage = ? AND rel_path = ?",
		projectID, stage, code+"/docs/"+name,
	).Scan(&rows); err != nil {
		return "", false, fmt.Errorf("review.submit: read artifacts row %s: %w", code+"/docs/"+name, err)
	}
	if rows == 0 {
		return "", false, nil
	}
	var member string
	err := s.st.DB().QueryRow(
		"SELECT role FROM runs WHERE project_id = ? AND stage = ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
		projectID, stage,
	).Scan(&member)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("review.submit: artifact %s has no producing run (fail-closed)", code+"/docs/"+name)
	}
	if err != nil {
		return "", false, fmt.Errorf("review.submit: read producing run for %s: %w", code+"/docs/"+name, err)
	}
	return member, true, nil
}

// workerFamily resolves one worker's model family by name from team.yaml
// (config.Team.Workers). Fail-closed: an unknown reviewer name is an error.
func (s *Service) workerFamily(name string) (string, error) {
	for _, w := range s.cfg.Team.Workers {
		if w.Name == name {
			return w.ModelFamily, nil
		}
	}
	return "", fmt.Errorf("rpc: reviewer %q not found in team.yaml workers (fail-closed)", name)
}

// producerFamily resolves the model family of the producing role for one
// stage: pipeline.yaml stage.Role -> team.yaml worker -> ModelFamily.
// Fail-closed on any unresolvable leg (unknown stage or role).
func (s *Service) producerFamily(stageID string) (string, error) {
	for _, st := range s.cfg.Pipeline.Stages {
		if st.ID == stageID {
			return s.workerFamily(st.Role)
		}
	}
	return "", fmt.Errorf("rpc: stage %q not declared in pipeline.yaml (fail-closed)", stageID)
}

// newRefID generates an application-side row ref with the given prefix.
func newRefID(prefix string) (string, error) {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("rpc: generate ref id: %w", err)
	}
	return prefix + hex.EncodeToString(buf), nil
}

// transitionParams are the project.transition inputs. reason falls back to
// justification_ref (spec section 10.1 names the latter).
type transitionParams struct {
	ProjectID        string `json:"project_id"`
	ToState          string `json:"to_state"`
	Reason           string `json:"reason"`
	JustificationRef string `json:"justification_ref"`
}

// projectTransition is the ONLY mutation path from agents/UI to the state
// machine (controller ruling 5). toState must be the next stage being
// entered, the "archived" close-out on the last stage, or a terminal request
// (reject/rejected, lose/lost_bid). The current open stage run is resolved,
// the gates evaluator runs, and sm.Advance applies the verdict: a failed gate
// sets the blocked overlay via sm (never direct SQL here) and the gate
// reason is returned to the caller.
func (s *Service) projectTransition(params json.RawMessage) (any, error) {
	var p transitionParams
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" || p.ToState == "" {
		return nil, invalidParam("project.transition: project_id and to_state are required")
	}
	reason := p.Reason
	if reason == "" {
		reason = p.JustificationRef
	}
	switch p.ToState {
	case "reject", "rejected":
		if err := s.sm.Reject(p.ProjectID, reason); err != nil {
			return nil, err
		}
		return s.transitionResult(p.ProjectID, "rejected")
	case "lose", "lost_bid":
		if err := s.sm.LoseBid(p.ProjectID, reason); err != nil {
			return nil, err
		}
		return s.transitionResult(p.ProjectID, "lost_bid")
	}
	if p.ToState == "archived" {
		return s.archiveProject(p)
	}
	if !s.isDeclaredStage(p.ToState) {
		return nil, invalidParam("project.transition: to_state %q is neither a declared stage, a terminal request, nor archived", p.ToState)
	}
	current, err := s.openStageOf(p.ProjectID)
	if err != nil && !errors.Is(err, errNoOpenRun) {
		return nil, err
	}
	if errors.Is(err, errNoOpenRun) {
		return s.startFirstStage(p.ProjectID, p.ToState)
	}
	next, ok := s.nextStageOf(current)
	if !ok {
		return nil, fmt.Errorf("rpc: project %s: stage %s is the last declared stage; use to_state \"archived\"", p.ProjectID, current)
	}
	if p.ToState != next {
		return nil, fmt.Errorf("rpc: to_state %q is not the next stage (current %s, next %s)", p.ToState, current, next)
	}
	if err := s.applyGateAndAdvance(p.ProjectID, current, next); err != nil {
		return nil, err
	}
	// M3a S2 variance note (spec W3/6a.3): leaving the S2 work-plan stage
	// with a passing gate checks the quote-vs-actual variance and records a
	// retro.note event when it is computable and above the configured
	// threshold. The transition has already committed — a note failure is
	// logged loudly and never reported as a failed transition (fail-visible,
	// not fail-closed: the note is observability, not a gate).
	if current == workPlanStageID && s.ret != nil {
		if nerr := s.ret.NoteWorkPlanGate(p.ProjectID); nerr != nil {
			log.Printf("rpc: S2 retro note failed project=%s (transition already applied): %v", p.ProjectID, nerr)
		}
	}
	return s.transitionResult(p.ProjectID, next)
}

// workPlanStageID is the stage whose gate exit triggers the S2 variance note
// (spec 6a.3 names S2 as the work-plan reconciliation stage).
const workPlanStageID = "S2"

// transition helpers: errNoOpenRun mirrors the sm sentinel for the expected
// absence of an open stage run.
var errNoOpenRun = errors.New("rpc: no open stage run")

// openStageOf reads the project's current open stage (finished_at IS NULL).
// sql.ErrNoRows maps to errNoOpenRun so callers can branch on it.
func (s *Service) openStageOf(projectID string) (string, error) {
	var stage string
	err := s.st.DB().QueryRow(
		"SELECT stage FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&stage)
	if err == sql.ErrNoRows {
		return "", fmt.Errorf("rpc: project %s: %w", projectID, errNoOpenRun)
	}
	if err != nil {
		return "", fmt.Errorf("rpc: read open stage run project=%s: %w", projectID, err)
	}
	return stage, nil
}

// declaredStages returns the stage ids in declared order.
func (s *Service) declaredStages() []string {
	out := make([]string, 0, len(s.cfg.Pipeline.Stages))
	for _, st := range s.cfg.Pipeline.Stages {
		out = append(out, st.ID)
	}
	return out
}

func (s *Service) isDeclaredStage(id string) bool {
	for _, st := range s.declaredStages() {
		if st == id {
			return true
		}
	}
	return false
}

// nextStageOf returns the stage after current; ok=false when current is the
// last declared stage (or unknown, which callers fail closed on earlier).
func (s *Service) nextStageOf(current string) (string, bool) {
	stages := s.declaredStages()
	for i, st := range stages {
		if st == current {
			if i+1 < len(stages) {
				return stages[i+1], true
			}
			return "", false
		}
	}
	return "", false
}

// startFirstStage handles the fresh-project case: no open run exists, so the
// only legal transition is into the first declared stage via sm.Start. A
// project with closed runs but no open one fails closed (sm.Start rejects
// the double-start).
func (s *Service) startFirstStage(projectID, toState string) (any, error) {
	stages := s.declaredStages()
	if len(stages) == 0 {
		return nil, fmt.Errorf("rpc: pipeline config declares no stages")
	}
	if toState != stages[0] {
		return nil, fmt.Errorf("rpc: project %s has no open stage run; first transition must be to the first declared stage %q, got %q",
			projectID, stages[0], toState)
	}
	if err := s.sm.Start(projectID); err != nil {
		return nil, err
	}
	return s.transitionResult(projectID, toState)
}

// applyGateAndAdvance runs the gates evaluator on the current stage and
// applies the verdict through sm.Advance. A failed gate sets the blocked
// overlay via sm (gate.failed event) and the gate reason is surfaced to the
// caller; the transition itself never writes state directly.
func (s *Service) applyGateAndAdvance(projectID, current, next string) error {
	res := s.ev.Check(projectID, current)
	if !res.Pass {
		log.Printf("rpc: transition %s->%s gate failed project=%s gate=%s: %s", current, next, projectID, res.GateID, res.Reason)
		if err := s.sm.AdvanceWithGate(projectID, res); err != nil {
			return fmt.Errorf("rpc: gate failed and block overlay failed: gate=%s sm=%v", res.Reason, err)
		}
		return fmt.Errorf("rpc: transition %s->%s blocked: %s", current, next, res.Reason)
	}
	if err := s.sm.AdvanceWithGate(projectID, res); err != nil {
		return err
	}
	log.Printf("rpc: transition %s->%s gate passed project=%s", current, next, projectID)
	return nil
}

// transitionResult reads the project status after a transition for the
// result payload.
func (s *Service) transitionResult(projectID, toState string) (any, error) {
	var status string
	if err := s.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", projectID).Scan(&status); err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("rpc: project %s not found", projectID)
		}
		return nil, fmt.Errorf("rpc: read project status %s: %w", projectID, err)
	}
	current := ""
	if st, err := s.openStageOf(projectID); err == nil {
		current = st
	}
	return map[string]any{"project_id": projectID, "to_state": toState, "current_stage": current, "status": status}, nil
}

// resumeParams are the project.resume inputs.
type resumeParams struct {
	ProjectID string `json:"project_id"`
}

// projectResume is the operator lever for the M3a per-task budget pause
// (spec 6a.4): it clears the paused overlay of the project's open stage run
// back to running via sm.ResumeRun (overlay only, projects.status untouched)
// and reports the resumed run's stage + state. The next dispatch stays
// operator-triggered — resume never auto re-dispatches. Resume on a
// non-paused run or an unknown project is a plain error, which the
// dispatcher maps onto the -32000 fail-closed business code.
func (s *Service) projectResume(params json.RawMessage) (any, error) {
	var p resumeParams
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ProjectID == "" {
		return nil, invalidParam("project.resume: project_id is required")
	}
	if err := s.sm.ResumeRun(p.ProjectID); err != nil {
		return nil, err
	}
	var stage, state string
	if err := s.st.DB().QueryRow(
		"SELECT stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		p.ProjectID,
	).Scan(&stage, &state); err != nil {
		return nil, fmt.Errorf("rpc: project.resume: read open stage run project=%s: %w", p.ProjectID, err)
	}
	log.Printf("rpc: project.resume project=%s stage=%s state=%s", p.ProjectID, stage, state)
	return map[string]any{"project_id": p.ProjectID, "stage": stage, "state": state}, nil
}

// archiveProject applies the last-stage close-out: the open run must be the
// final declared stage; the gates verdict routes through sm.Advance, whose
// last-stage pass archives the project (projects.status=archived).
func (s *Service) archiveProject(p transitionParams) (any, error) {
	current, err := s.openStageOf(p.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("rpc: project %s: %v (archived applies from the last stage)", p.ProjectID, err)
	}
	stages := s.declaredStages()
	if current != stages[len(stages)-1] {
		return nil, fmt.Errorf("rpc: to_state archived requires the last declared stage %q as open run, got %q",
			stages[len(stages)-1], current)
	}
	if err := s.applyGateAndAdvance(p.ProjectID, current, "archived"); err != nil {
		return nil, err
	}
	return s.transitionResult(p.ProjectID, "archived")
}

func (s *Service) approvalRequest(params json.RawMessage) (any, error) {
	var p struct {
		SubjectType string `json:"subject_type"`
		SubjectHash string `json:"subject_hash"`
		Action      string `json:"action"`
		ProjectID   string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	// M3a: optional project binding — when present, project_id must
	// reference an existing project (-32602 otherwise); absent/empty keeps
	// the legacy unbound behavior for existing callers.
	if p.ProjectID != "" {
		var code string
		err := s.st.DB().QueryRow("SELECT code FROM projects WHERE id = ?", p.ProjectID).Scan(&code)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, invalidParam("approval.request: project_id %q does not reference an existing project", p.ProjectID)
		}
		if err != nil {
			return nil, fmt.Errorf("rpc: approval.request: read project %s: %w", p.ProjectID, err)
		}
	}
	id, err := s.apr.Request(p.SubjectType, p.SubjectHash, p.Action, p.ProjectID)
	if err != nil {
		return nil, err
	}
	return map[string]any{"id": id}, nil
}

// priceOverrideRe is the shape accepted for approval.decide price_override:
// a positive price with up to 12 integer digits and at most 2 decimals.
var priceOverrideRe = regexp.MustCompile(`^\d{1,12}(\.\d{1,2})?$`)

func (s *Service) approvalDecide(params json.RawMessage) (any, error) {
	var p struct {
		ID            int64   `json:"id"`
		Decision      string  `json:"decision"`
		PriceOverride *string `json:"price_override"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.ID <= 0 {
		return nil, invalidParam("approval.decide: id must be a positive approval rowid")
	}
	// Validate price_override at the RPC boundary, before approvals.Decide
	// touches any state: nil = unchanged; a whitespace-trimmed empty string
	// clears the price; anything else must match the price shape and parse
	// to a value > 0. The trimmed value is what gets stored so retro
	// variance sees a canonical, ParseFloat-ready form.
	price := p.PriceOverride
	if price != nil {
		trimmed := strings.TrimSpace(*price)
		if trimmed == "" {
			price = &trimmed
		} else {
			if !priceOverrideRe.MatchString(trimmed) {
				return nil, invalidParam("approval.decide: invalid param: price_override %q (want a positive price: up to 12 integer digits, optional 1-2 decimals)", *price)
			}
			v, err := strconv.ParseFloat(trimmed, 64)
			if err != nil || v <= 0 {
				return nil, invalidParam("approval.decide: invalid param: price_override %q must be greater than zero", *price)
			}
			price = &trimmed
		}
	}
	if err := s.apr.Decide(p.ID, p.Decision, price); err != nil {
		return nil, err
	}
	return map[string]any{"id": p.ID, "decision": p.Decision}, nil
}

func (s *Service) approvalList(_ json.RawMessage) (any, error) {
	rows, err := s.apr.List()
	if err != nil {
		return nil, err
	}
	return map[string]any{"approvals": rows, "count": len(rows)}, nil
}

func (s *Service) readinessStatus(_ json.RawMessage) (any, error) {
	if s.readiness == nil {
		return nil, errReadiness
	}
	return s.readiness.Status(), nil
}

func (s *Service) readinessProbe(params json.RawMessage) (any, error) {
	if s.readiness == nil {
		return nil, errReadiness
	}
	var p struct {
		Item string `json:"item"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Item == "" {
		return nil, invalidParam("readiness.probe: item must not be empty")
	}
	return s.readiness.Probe(p.Item)
}

func (s *Service) configGet(_ json.RawMessage) (any, error) {
	return s.cfg, nil
}

func (s *Service) configValidate(_ json.RawMessage) (any, error) {
	if err := s.cfg.Validate(); err != nil {
		log.Printf("rpc: config.validate: invalid: %v", err)
		return map[string]any{"valid": false, "error": err.Error()}, nil
	}
	return map[string]any{"valid": true}, nil
}

// auditQuery returns the paginated event stream (entity, entity_id,
// after_seq, limit filters, ordered by seq) directly from the events table.
// The payload JSON is decoded for the response; prev_hash rides along so a
// UI can render chain continuity.
func (s *Service) auditQuery(params json.RawMessage) (any, error) {
	var p struct {
		Entity   string `json:"entity"`
		EntityID string `json:"entity_id"`
		AfterSeq int64  `json:"after_seq"`
		Limit    int    `json:"limit"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	if p.Limit <= 0 {
		p.Limit = 200
	}
	if p.Limit > 1000 {
		p.Limit = 1000
	}
	q := "SELECT rowid, id, ts, type, entity, entity_id, payload_json, COALESCE(prev_hash, '') FROM events WHERE rowid > ?"
	args := []any{p.AfterSeq}
	if p.Entity != "" {
		q += " AND entity = ?"
		args = append(args, p.Entity)
	}
	if p.EntityID != "" {
		q += " AND entity_id = ?"
		args = append(args, p.EntityID)
	}
	q += " ORDER BY rowid ASC LIMIT ?"
	args = append(args, p.Limit)
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("rpc: audit query: %w", err)
	}
	defer rows.Close()
	out := []map[string]any{}
	lastSeq := p.AfterSeq
	for rows.Next() {
		var seq int64
		var id, ts, typ, entity, entityID, payloadJSON, prevHash string
		if err := rows.Scan(&seq, &id, &ts, &typ, &entity, &entityID, &payloadJSON, &prevHash); err != nil {
			return nil, fmt.Errorf("rpc: audit scan: %w", err)
		}
		var payload any
		if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
			payload = map[string]any{"raw": payloadJSON}
		}
		out = append(out, map[string]any{
			"seq": seq, "id": id, "ts": ts, "type": typ,
			"entity": entity, "entity_id": entityID, "payload": payload, "prev_hash": prevHash,
		})
		lastSeq = seq
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rpc: audit iterate: %w", err)
	}
	return map[string]any{"events": out, "count": len(out), "next_after_seq": lastSeq}, nil
}

// costsReport aggregates the costs table: per-row listing plus token and
// cost totals, optionally scoped to one project. No pricing math happens
// here - est_cost values are read as stored.
func (s *Service) costsReport(params json.RawMessage) (any, error) {
	var p struct {
		ProjectID string `json:"project_id"`
	}
	if err := decodeParams(params, &p); err != nil {
		return nil, err
	}
	q := "SELECT id, project_id, stage, COALESCE(task_ref, ''), tokens_in, tokens_out, est_cost, COALESCE(source, '') FROM costs"
	var args []any
	if p.ProjectID != "" {
		q += " WHERE project_id = ?"
		args = append(args, p.ProjectID)
	}
	q += " ORDER BY rowid ASC"
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("rpc: costs report: %w", err)
	}
	defer rows.Close()
	type costRow struct {
		ID        string  `json:"id"`
		ProjID    string  `json:"project_id"`
		Stage     string  `json:"stage"`
		TaskRef   string  `json:"task_ref"`
		TokensIn  int64   `json:"tokens_in"`
		TokensOut int64   `json:"tokens_out"`
		EstCost   float64 `json:"est_cost"`
		Source    string  `json:"source"`
	}
	out := []costRow{}
	var sumIn, sumOut int64
	var sumCost float64
	for rows.Next() {
		var r costRow
		if err := rows.Scan(&r.ID, &r.ProjID, &r.Stage, &r.TaskRef, &r.TokensIn, &r.TokensOut, &r.EstCost, &r.Source); err != nil {
			return nil, fmt.Errorf("rpc: costs scan: %w", err)
		}
		sumIn += r.TokensIn
		sumOut += r.TokensOut
		sumCost += r.EstCost
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rpc: costs iterate: %w", err)
	}
	return map[string]any{
		"project_id": p.ProjectID,
		"rows":       out,
		"count":      len(out),
		"totals": map[string]any{
			"tokens_in":  sumIn,
			"tokens_out": sumOut,
			"est_cost":   sumCost,
		},
	}, nil
}
