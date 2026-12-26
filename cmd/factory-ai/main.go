// Command factory-ai is the M0 control plane binary: it wires config, store,
// event log, artifact tree, lead intake, state machine, gates, approvals,
// readiness probes, and serves the JSON-RPC control surface over a Unix
// domain socket. Flags: --dir (data root, default ~/.fusion/factory-ai or
// FUSION_FACTORY_AI_DIR), --config-root (default <dir>/config), --socket
// (default <dir>/factory-ai.sock), --studio-sock (default FUSION_STUDIO_SOCKET
// or /tmp/fusion-studio.sock).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/dahai80/factory-ai/internal/accesspolicy"
	"github.com/dahai80/factory-ai/internal/approvals"
	"github.com/dahai80/factory-ai/internal/commerce"
	"github.com/dahai80/factory-ai/internal/commercial"
	"github.com/dahai80/factory-ai/internal/compliance"
	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/connector"
	"github.com/dahai80/factory-ai/internal/dispatch"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/evidence"
	"github.com/dahai80/factory-ai/internal/gates"
	"github.com/dahai80/factory-ai/internal/harness"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/ledger"
	"github.com/dahai80/factory-ai/internal/operations"
	"github.com/dahai80/factory-ai/internal/outbound"
	"github.com/dahai80/factory-ai/internal/ownership"
	"github.com/dahai80/factory-ai/internal/pilot"
	"github.com/dahai80/factory-ai/internal/production"
	"github.com/dahai80/factory-ai/internal/readiness"
	"github.com/dahai80/factory-ai/internal/report"
	"github.com/dahai80/factory-ai/internal/retro"
	"github.com/dahai80/factory-ai/internal/rpc"
	"github.com/dahai80/factory-ai/internal/seed"
	"github.com/dahai80/factory-ai/internal/sidecar"
	"github.com/dahai80/factory-ai/internal/sm"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/studioclient"
	"github.com/dahai80/factory-ai/internal/tree"
)

const (
	dbFilename   = "factory-ai.db"
	sockFilename = "factory-ai.sock"

	// defaultHTTPAddr is the loopback TCP control-plane bind (settlement
	// P7, issue #27): registered in the monorepo port-registry.yaml
	// (11500-11599 business segment). Loopback-only by construction —
	// rpc.ListenHTTP refuses any non-loopback bind.
	defaultHTTPAddr = "127.0.0.1:11519"

	// daemonVersion is stamped by the release workflow via -ldflags and
	// printed by --version (the Homebrew formula's test block uses it).
	daemonVersion = "0.1.15"

	// Channel-bridge sidecar (M2 task 8): the script ships in this repo under
	// sidecar/channel-bridge; the poller cadence is fixed at one minute.
	emailSeenRel = "email-seen.json"
	pollInterval = time.Minute
)

// readinessAdapter adapts readiness.Service (Status returns a concrete
// struct, Probe returns no error) to the rpc.ReadinessAPI interface.
type readinessAdapter struct {
	svc *readiness.Service
}

func (a readinessAdapter) Status() any { return a.svc.Status() }

func (a readinessAdapter) Probe(name string) (any, error) {
	return a.svc.Probe(name), nil
}

// resolveDir computes the data root: --dir flag, then FUSION_FACTORY_AI_DIR,
// then ~/.fusion/factory-ai.
func resolveDir(flagVal string) (string, error) {
	if flagVal != "" {
		return flagVal, nil
	}
	if env := os.Getenv("FUSION_FACTORY_AI_DIR"); env != "" {
		return env, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".fusion", "factory-ai"), nil
}

// resolveSocketPath computes the UDS path: --socket flag, then
// <dir>/factory-ai.sock.
func resolveSocketPath(flagVal, dir string) string {
	if flagVal != "" {
		return flagVal
	}
	return filepath.Join(dir, sockFilename)
}

// resolveStudioSock computes the agent-studio UDS path: --studio-sock flag,
// then FUSION_STUDIO_SOCKET, then /tmp/fusion-studio.sock.
func resolveStudioSock(flagVal string) string {
	if flagVal != "" {
		return flagVal
	}
	if env := os.Getenv("FUSION_STUDIO_SOCKET"); env != "" {
		return env
	}
	return "/tmp/fusion-studio.sock"
}

// resolveSidecarPython finds the interpreter for the channel-bridge sidecar:
// FUSION_FACTORY_AI_SIDECAR_PYTHON, then the shared workspace venv next to the
// config root, then a bare python3.12 / python3 on PATH. Empty means no
// usable interpreter (the sidecar is not wired and callers fail closed).
func resolveSidecarPython(configRoot string) string {
	if env := os.Getenv("FUSION_FACTORY_AI_SIDECAR_PYTHON"); env != "" {
		return env
	}
	candidates := []string{
		filepath.Join(configRoot, "..", ".venv", "bin", "python"),
		"python3.12",
		"python3",
	}
	for _, py := range candidates {
		if strings.ContainsRune(py, os.PathSeparator) {
			if _, err := os.Stat(py); err == nil {
				return py
			}
			continue
		}
		if _, err := exec.LookPath(py); err == nil {
			return py
		}
	}
	return ""
}

// resolveSidecarScript resolves the channel-bridge main.py path:
// FUSION_FACTORY_AI_SIDECAR_SCRIPT, then <module root>/sidecar/
// channel-bridge/main.py, where the module root is the parent of the
// directory holding the running binary (bin/factory-ai at the repo root).
// Empty means unresolved; callers fail closed with a loud log line.
func resolveSidecarScript() string {
	if env := os.Getenv("FUSION_FACTORY_AI_SIDECAR_SCRIPT"); env != "" {
		return env
	}
	exe, err := os.Executable()
	if err != nil {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Join(filepath.Dir(filepath.Dir(exe)), "sidecar", "channel-bridge", "main.py")
}

// emailPollConfig reports whether email polling may run: the email source
// must declare its credential ref, IMAP account fields, and at least one
// selection rule (no rules = no polling, fail-closed). The reason string
// explains a negative decision for the startup log.
func emailPollConfig(cfg *config.Config) (config.SourceConfig, bool, string) {
	src, ok := cfg.Sources["email"]
	if !ok || src.Kind != "email" {
		return config.SourceConfig{}, false, "no email source configured"
	}
	if src.Credential == "" {
		return src, false, "email source has no credential reference"
	}
	if src.Host == "" || src.Username == "" {
		return src, false, "email source has no imap host/username"
	}
	if len(src.Rules) == 0 {
		return src, false, "email source declares no selection rules (fail-closed)"
	}
	return src, true, ""
}

// wireSidecar builds the channel-bridge client and attaches it to the
// outbound transport, the rpc mailbox surface (source.browse/source.ingest),
// the readiness email probe, and (when the email source is fully configured)
// the lead poller. A construction failure is logged loudly but not fatal:
// outbound stays draft-only, the mailbox RPCs fail closed, and the readiness
// email leg degrades.
func wireSidecar(ctx context.Context, cfg *config.Config, configRoot, dataDir string, leads *lead.Service, rds *readiness.Service, ob *outbound.Service, svc *rpc.Service) {
	python := resolveSidecarPython(configRoot)
	script := resolveSidecarScript()
	sc, err := sidecar.New(python, script)
	if err != nil {
		log.Printf("factory-ai: channel-bridge sidecar not wired (%v): outbound stays draft-only, email leg degraded", err)
		return
	}
	svc.SetMailbox(sc)
	// applySendConfig resolves outbound.yaml and re-applies the sidecar SMTP
	// connection. Used once at boot and re-run by outbound.config.update via
	// SetOutboundReconfig, so an editor change reaches the live transmit
	// path without a daemon restart.
	applySendConfig := func() error {
		obCfg, err := readiness.LoadOutboundConfig(filepath.Join(configRoot, "outbound.yaml"))
		if err != nil {
			return err
		}
		credential := obCfg.Transmit.Credential
		if credential == "" {
			credential = obCfg.Credential
		}
		sc.SetSendConfig(sidecar.SendConfig{
			Host: obCfg.SMTPHost, Port: obCfg.SMTPPort, From: obCfg.From,
			Username: obCfg.Username, Credential: credential,
		})
		return nil
	}
	if err := applySendConfig(); err != nil {
		log.Printf("factory-ai: outbound.yaml unreadable, sidecar sends disabled until transmit is configured: %v", err)
	}
	svc.SetOutboundReconfig(applySendConfig)
	ob.SetSidecar(sc)

	emailSrc, pollEnabled, reason := emailPollConfig(cfg)
	healthParams := sidecar.HealthParams{
		Host: emailSrc.Host, Username: emailSrc.Username, Credential: emailSrc.Credential,
	}
	rds.SetEmailHealth(func() error {
		return sc.CheckEmail(context.Background(), healthParams)
	})
	if !pollEnabled {
		log.Printf("factory-ai: email polling disabled: %s", reason)
		return
	}
	rules := make([]sidecar.SelectionRule, 0, len(emailSrc.Rules))
	for _, r := range emailSrc.Rules {
		rules = append(rules, sidecar.SelectionRule{Field: r.Field, Matches: r.Matches})
	}
	params := sidecar.PollEmailParams{
		Host:       emailSrc.Host,
		Username:   emailSrc.Username,
		Folder:     emailSrc.Folder,
		PollLimit:  emailSrc.PollLimit,
		Credential: emailSrc.Credential,
		Rules:      rules,
		SeenPath:   filepath.Join(dataDir, emailSeenRel),
	}
	poller := sidecar.NewPoller(sc, leads, params, pollInterval)
	go poller.Run(ctx)
	log.Printf("factory-ai: email polling started folder=%q rules=%d seen=%s", params.Folder, len(rules), params.SeenPath)
}

// wireReport wires the weekly commercial report service (M2 task 10): the
// aggregation/artifact service on the RPC surface, its dedicated sidecar
// send transport (report.credential when configured — a separate client so
// the report credential never replaces the outbound one), and the build
// ticker firing every report.interval (default weekly, first fire after one
// full interval). Every degraded leg (unreadable config, no interpreter, no
// recipient) logs loudly and leaves the report artifact-only.
func wireReport(ctx context.Context, cfg *config.Config, configRoot, dataDir string, st *store.Store, evlog *events.Log, svc *rpc.Service) {
	rep := report.New(cfg, st, evlog, dataDir)
	svc.SetReport(rep)

	obCfg, err := readiness.LoadOutboundConfig(filepath.Join(configRoot, "outbound.yaml"))
	switch {
	case err != nil:
		log.Printf("factory-ai: report self-send not wired: outbound.yaml unreadable (%v), report stays artifact-only", err)
	case obCfg.Report.To == "":
		log.Printf("factory-ai: report self-send disabled: no report recipient in outbound.yaml (artifact-only)")
	default:
		python := resolveSidecarPython(configRoot)
		script := resolveSidecarScript()
		sc, serr := sidecar.New(python, script)
		if serr != nil {
			log.Printf("factory-ai: report sidecar not wired (%v): report stays artifact-only", serr)
		} else {
			credential := obCfg.Report.Credential
			if credential == "" {
				credential = obCfg.Transmit.Credential
			}
			if credential == "" {
				credential = obCfg.Credential
			}
			sc.SetSendConfig(sidecar.SendConfig{
				Host: obCfg.SMTPHost, Port: obCfg.SMTPPort, From: obCfg.From,
				Username: obCfg.Username, Credential: credential,
			})
			rep.SetSidecar(sc)
			log.Printf("factory-ai: report self-send wired to=%s credential_ref=%s", obCfg.Report.To, credential)
		}
	}

	interval := report.IntervalFromConfig(configRoot)
	go reportTicker(ctx, rep, interval)
}

// wireCommercial wires the V2.2.1 commercial backends (plan Task 10): access
// policy, commercial intents, production correlation, operations lifecycle,
// compliance, evidence, ownership, ledger, pilot import, and business
// reporting. Every method fails closed until this runs; a construction
// failure is fatal because the commercial surface is the daemon's contract.
// Ownership (P5 settlement) is the fusion-identity client: FUSION_IDENTITY_URL
// (default http://127.0.0.1:11470) + FUSION_IDENTITY_SERVICE_TOKEN; without a
// token the backend stays nil and the ownership RPCs fail closed.
func wireCommercial(ctx context.Context, st *store.Store, configRoot, dataDir string, svc *rpc.Service) {
	policies := accesspolicy.New(st)
	comm := commercial.New(st, policies)
	prod := production.New(st)
	// Compliance (P2 settlement) is the fusion-guard client: the guard
	// daemon's guard.compliance.* surface (peercred auth, no token). The
	// backend wires when FUSION_GUARD_SOCK is set or the default socket
	// exists; otherwise compliance RPCs fail closed.
	guardSock := os.Getenv("FUSION_GUARD_SOCK")
	if guardSock == "" {
		guardSock = "/tmp/fusion-guard.sock"
	}
	var comp *compliance.Client
	if _, err := os.Stat(guardSock); err == nil {
		comp = compliance.NewClient(guardSock)
		comp.Secret = resolveGuardSecret()
		log.Printf("factory-ai: compliance settled to fusion-guard sock=%s", guardSock)
	} else {
		log.Printf("factory-ai: compliance backend absent: guard socket %s not found (compliance RPCs fail closed)", guardSock)
	}
	// P1 settlement cutover (dahai80/fusion-evidence#2/#4): when the
	// fusion-evidence daemon socket is configured, the blob-store authority
	// moves there; otherwise the local store stays (gated deletion — the
	// legacy path retires only once the remote path is proven in deploy).
	var ev evidence.Backend
	if evSock := os.Getenv("FUSION_EVIDENCE_SOCK"); evSock != "" {
		ev = &evidence.RemoteStore{SockPath: evSock, TokenFile: os.Getenv("FUSION_EVIDENCE_TOKEN_FILE")}
		log.Printf("factory-ai: evidence settled to fusion-evidence sock=%s", evSock)
	} else {
		ev = evidence.New(filepath.Join(dataDir, "evidence"), st)
		log.Printf("factory-ai: evidence store local (FUSION_EVIDENCE_SOCK unset; legacy path)")
	}
	var own *ownership.Client
	identityURL := os.Getenv("FUSION_IDENTITY_URL")
	if identityURL == "" {
		identityURL = "http://127.0.0.1:11470"
	}
	if token := os.Getenv("FUSION_IDENTITY_SERVICE_TOKEN"); token != "" {
		own = ownership.NewClient(identityURL, token)
		log.Printf("factory-ai: ownership settled to fusion-identity url=%s", identityURL)
	} else {
		log.Printf("factory-ai: ownership backend absent: FUSION_IDENTITY_SERVICE_TOKEN not set (ownership RPCs fail closed)")
	}
	// Commerce (P4 settlement) is the fusion-commerce client:
	// FUSION_COMMERCE_URL (default http://127.0.0.1:11512) +
	// FUSION_COMMERCE_TOKEN; without a token the backend stays nil and the
	// commission RPCs fail closed.
	var com *commerce.Client
	commerceURL := os.Getenv("FUSION_COMMERCE_URL")
	if commerceURL == "" {
		commerceURL = "http://127.0.0.1:11512"
	}
	if token := os.Getenv("FUSION_COMMERCE_TOKEN"); token != "" {
		com = commerce.NewClient(commerceURL, token)
		log.Printf("factory-ai: commission settled to fusion-commerce url=%s", commerceURL)
	} else {
		log.Printf("factory-ai: commerce backend absent: FUSION_COMMERCE_TOKEN not set (commission RPCs fail closed)")
	}
	// Operations preflight compares the latest compliance pass atomically
	// (contract 05); the guard is the compliance client itself. Keep the
	// nil-interface contract: a nil *compliance.Client inside a non-nil
	// interface would defeat every != nil fail-closed check.
	var guard compliance.Guard
	if comp != nil {
		guard = comp
	}
	ops := operations.New(st, comm, prod, guard)
	led := ledger.New(st)
	pil := pilot.New(st)
	biz := report.NewBusiness(st)
	svc.SetCommercialBackends(rpc.CommercialBackends{
		Policies: policies, Commercial: comm, Production: prod, Operations: ops,
		Compliance: comp, Evidence: ev,
		Ownership: own, Commerce: com, Ledger: led, Pilot: pil, Business: biz,
	})
	log.Printf("factory-ai: commercial backends wired dir=%s", dataDir)
}

// reportTicker builds one report per interval until shutdown. A build
// refusal (red-line) or failure is logged loudly and retried on the next
// tick — never fatal, never silently dropped.
func reportTicker(ctx context.Context, rep *report.Service, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	log.Printf("factory-ai: report ticker started interval=%s", interval)
	for {
		select {
		case <-ctx.Done():
			log.Printf("factory-ai: report ticker stopped")
			return
		case <-ticker.C:
			if _, err := rep.Build(); err != nil {
				log.Printf("factory-ai: weekly report build failed (retry next tick): %v", err)
			}
		}
	}
}

// openListener creates the UDS listener. The default path goes through
// rpc.Listen (stale-socket cleanup + data dir creation); an explicit --socket
// override is honored verbatim with the same semantics.
func openListener(sockPath, dir string) (net.Listener, error) {
	if sockPath == filepath.Join(dir, sockFilename) {
		return rpc.Listen(dir)
	}
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o755); err != nil {
		return nil, fmt.Errorf("create socket dir %s: %w", filepath.Dir(sockPath), err)
	}
	if _, err := os.Lstat(sockPath); err == nil {
		if err := os.Remove(sockPath); err != nil {
			return nil, fmt.Errorf("remove stale socket %s: %w", sockPath, err)
		}
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", sockPath, err)
	}
	log.Printf("factory-ai: listening on %s", sockPath)
	return ln, nil
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)

	dirFlag := flag.String("dir", "", "data root directory (overrides FUSION_FACTORY_AI_DIR)")
	configRootFlag := flag.String("config-root", "", "configuration root directory (empty = <dir>/config)")
	socketFlag := flag.String("socket", "", "UDS path override (empty = <dir>/factory-ai.sock)")
	httpAddrFlag := flag.String("http-addr", "", "loopback TCP control-plane address (default 127.0.0.1:11519; FUSION_FACTORY_AI_HTTP_ADDR overrides the default; the literal value off disables the TCP plane for UDS-only deployments)")
	versionFlag := flag.Bool("version", false, "print the daemon version and exit")
	studioSockFlag := flag.String("studio-sock", "", "agent-studio UDS path (empty = FUSION_STUDIO_SOCKET or /tmp/fusion-studio.sock)")
	flag.Parse()
	if *versionFlag {
		fmt.Println(daemonVersion)
		return
	}

	dir, err := resolveDir(*dirFlag)
	if err != nil {
		log.Fatalf("factory-ai: %v", err)
	}
	configRoot := *configRootFlag
	if configRoot == "" {
		configRoot = filepath.Join(dir, "config")
	}
	sockPath := resolveSocketPath(*socketFlag, dir)
	studioSock := resolveStudioSock(*studioSockFlag)
	dbPath := filepath.Join(dir, dbFilename)
	httpAddr := *httpAddrFlag
	if httpAddr == "" && os.Getenv("FUSION_FACTORY_AI_HTTP_ADDR") != "" {
		httpAddr = os.Getenv("FUSION_FACTORY_AI_HTTP_ADDR")
	}
	if httpAddr == "" {
		httpAddr = defaultHTTPAddr
	}
	httpDisabled := httpAddr == "off"
	log.Printf("factory-ai: starting dir=%s config_root=%s socket=%s studio_sock=%s db=%s http=%s",
		dir, configRoot, sockPath, studioSock, dbPath, httpAddr)

	// First-run bootstrap: write the default template set into a fresh
	// config root (additive only — deployed files are never overwritten).
	// PyPI / Homebrew installs ship no config directory, and the probes
	// then guide the operator to the placeholders that need real values.
	if _, err := seed.Seed(configRoot); err != nil {
		log.Fatalf("factory-ai: %v", err)
	}

	cfg, err := config.Load(configRoot)
	if err != nil {
		log.Fatalf("factory-ai: load config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("factory-ai: config invalid: %v", err)
	}
	log.Printf("factory-ai: config validated")

	policyData, err := os.ReadFile(cfg.PolicyPath)
	if err != nil {
		log.Fatalf("factory-ai: read requirements policy %s: %v", cfg.PolicyPath, err)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Fatalf("factory-ai: create data dir %s: %v", dir, err)
	}
	log.Printf("factory-ai: data dir ready dir=%s", dir)

	st, err := store.Open(dbPath)
	if err != nil {
		log.Fatalf("factory-ai: open store: %v", err)
	}
	if err := st.Migrate(); err != nil {
		_ = st.Close()
		log.Fatalf("factory-ai: migrate store: %v", err)
	}
	evlog := events.New(st.DB())
	tr := tree.New(dir)
	leads := lead.New(st, evlog, tr, policyData)
	smm := sm.New(&cfg.Pipeline, st, evlog)
	ev := gates.New(st, &cfg.Pipeline, configRoot)
	apr := approvals.New(st, evlog)
	// Approvals (P3 settlement) use the fusion-harness gates CAS as the
	// decision-concurrency authority when the daemon's socket exists
	// (FUSION_HARNESS_SOCKET, default $FUSION_HOME/run/harness.sock with
	// FUSION_HOME defaulting to ~/.fusion, matching harness start.sh).
	// Without the socket the pre-cutover local-only decide path stays.
	harnessSock := os.Getenv("FUSION_HARNESS_SOCKET")
	if harnessSock == "" {
		fusionHome := os.Getenv("FUSION_HOME")
		if fusionHome == "" {
			fusionHome = filepath.Join(os.Getenv("HOME"), ".fusion")
		}
		harnessSock = filepath.Join(fusionHome, "run", "harness.sock")
	}
	if _, err := os.Stat(harnessSock); err == nil {
		apr.SetGates(harness.NewClient(harnessSock))
		log.Printf("factory-ai: approvals decision authority settled to fusion-harness sock=%s", harnessSock)
	} else {
		log.Printf("factory-ai: harness gates absent: socket %s not found (approvals decide locally)", harnessSock)
	}
	rds := readiness.New(cfg, tr, studioSock)
	ret := retro.New(cfg, st, evlog, apr, configRoot)
	smm.SetArchiveHook(ret.ArchiveHook)
	svc := rpc.New(st, evlog, tr, cfg, ev, smm, apr, leads, configRoot, filepath.Join(configRoot, "ai-template"))
	svc.SetConfigRoot(configRoot) // outbound.config.* + source.rules.apply write-backs target the deployed config root
	svc.SetRetro(ret)
	svc.SetReadiness(readinessAdapter{svc: rds})
	disp := dispatch.New(cfg, studioclient.New(studioSock), st, evlog, configRoot)
	disp.SetPauseHook(smm.PauseRun)
	disp.SweepZombieRuns()
	svc.SetDispatch(disp)
	ob := outbound.New(cfg, st, evlog, dir)
	svc.SetOutbound(ob)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	wireSidecar(ctx, cfg, configRoot, dir, leads, rds, ob, svc)
	wireReport(ctx, cfg, configRoot, dir, st, evlog, svc)
	wireCommercial(ctx, st, configRoot, dir, svc)

	// Platform connector (M2 task 9, dormant v1): the poller no-ops without
	// credentials (single log line, no goroutine) and shares the lead
	// service so polled leads take the exact lead.create path. Its state
	// feeds readiness P5 and the platform.status RPC.
	poller := connector.New(cfg, st, evlog, leads)
	svc.SetPlatformStatus(func() (string, string) { return poller.Status(), poller.Detail() })
	rds.SetPlatformStatus(func() (string, string) { return poller.Status(), poller.Detail() })
	poller.Start(ctx)

	ln, err := openListener(sockPath, dir)
	if err != nil {
		_ = st.Close()
		log.Fatalf("factory-ai: open listener: %v", err)
	}
	rds.Start(ctx)

	serveErr := make(chan error, 1)
	go func() { serveErr <- svc.Serve(ln) }()

	// TCP HTTP control plane (settlement P7, issue #27): same JSON-RPC
	// method surface over POST, loopback bind enforced by rpc.ListenHTTP.
	// --http-addr off / FUSION_FACTORY_AI_HTTP_ADDR=off disables it
	// (UDS-only deployments).
	httpSrv := &http.Server{Handler: rpc.HTTPHandler(svc), ReadHeaderTimeout: 10 * time.Second}
	httpErr := make(chan error, 1)
	if httpDisabled {
		go func() { httpErr <- nil }()
	} else {
		httpLn, err := rpc.ListenHTTP(httpAddr)
		if err != nil {
			_ = ln.Close()
			_ = st.Close()
			log.Fatalf("factory-ai: open http control plane: %v", err)
		}
		go func() { httpErr <- httpSrv.Serve(httpLn) }()
	}

	var runErr error
	select {
	case err := <-serveErr:
		if err != nil {
			log.Printf("factory-ai: serve terminated with error: %v", err)
			runErr = err
		}
	case err := <-httpErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("factory-ai: http control plane terminated with error: %v", err)
			runErr = err
		}
	case <-ctx.Done():
		log.Printf("factory-ai: shutdown signal received, closing listeners")
	}
	stop()
	if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("factory-ai: close listener: %v", err)
	}
	if err := httpSrv.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) && !httpDisabled {
		log.Printf("factory-ai: close http control plane: %v", err)
	}
	if runErr == nil {
		// Signal-initiated shutdown: wait for both serve loops to exit.
		if err := <-serveErr; err != nil {
			log.Printf("factory-ai: serve returned error during shutdown: %v", err)
			runErr = err
		}
		<-httpErr
	}
	if err := st.Close(); err != nil {
		log.Printf("factory-ai: close store: %v", err)
		if runErr == nil {
			runErr = err
		}
	}
	if err := os.Remove(sockPath); err != nil && !os.IsNotExist(err) {
		log.Printf("factory-ai: remove socket %s: %v", sockPath, err)
	}
	log.Printf("factory-ai: shutdown complete dir=%s", dir)
	if runErr != nil {
		os.Exit(1)
	}
}

// resolveGuardSecret reads the guard daemon's shared secret (§12.1): env
// FUSION_GUARD_SHARED_SECRET first, then the dev keyfile the guard start.sh
// persists. Empty = unset secret (the daemon skips the check in that mode).
func resolveGuardSecret() string {
	if v := strings.TrimSpace(os.Getenv("FUSION_GUARD_SHARED_SECRET")); v != "" {
		return v
	}
	if raw, err := os.ReadFile(filepath.Join(os.Getenv("HOME"), ".fusion-guard", "shared-secret")); err == nil {
		return strings.TrimSpace(string(raw))
	}
	return ""
}
