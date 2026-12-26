package main

// End-to-end smoke test: builds the factory-ai binary, spawns it against temp
// data/config roots, drives the M0 control plane over the UDS JSON-RPC
// surface (hello, lead, project, gates, approvals, audit), verifies the
// event chain directly on SQLite, and checks graceful shutdown on SIGTERM.

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
)

const (
	e2eDialTimeout    = 10 * time.Second
	e2eDialPoll       = 100 * time.Millisecond
	e2eRPCTimeout     = 10 * time.Second
	e2eShutdownWait   = 10 * time.Second
	e2eLogTailLines   = 40
	e2eHelloName      = "factory-ai"
	e2eHelloVersion   = "0.1.0"
	e2eSeededCode     = "ai-0001"
	e2eExpectedCode   = "ai-0002"
	e2eQuoteFileName  = "quote-001.md"
	e2eReportFileName = "acceptance-report"
)

// e2eRPC is a minimal newline-delimited JSON-RPC 2.0 client for the test.
type e2eRPC struct {
	t    *testing.T
	conn net.Conn
	next int64
}

// call sends one request and returns the decoded result map; a wire error or
// transport failure fails the test.
func (c *e2eRPC) call(method string, params any) map[string]any {
	c.t.Helper()
	res, err := c.roundTrip(method, params)
	if err != nil {
		c.t.Fatalf("rpc %s: %v", method, err)
	}
	if res.err != nil {
		c.t.Fatalf("rpc %s: unexpected error code=%d message=%q", method, res.err.code, res.err.message)
	}
	return res.result
}

// callErr sends one request and expects a JSON-RPC error; it returns the
// error code and message.
func (c *e2eRPC) callErr(method string, params any) (int, string) {
	c.t.Helper()
	res, err := c.roundTrip(method, params)
	if err != nil {
		c.t.Fatalf("rpc %s: %v", method, err)
	}
	if res.err == nil {
		c.t.Fatalf("rpc %s: expected an error, got result %v", method, res.result)
	}
	return res.err.code, res.err.message
}

// rpcError is the error object of a JSON-RPC response.
type rpcError struct {
	code    int
	message string
}

// rpcResponse is one decoded response envelope.
type rpcResponse struct {
	result map[string]any
	err    *rpcError
}

// roundTrip writes one request line and reads one response line.
func (c *e2eRPC) roundTrip(method string, params any) (rpcResponse, error) {
	c.next++
	paramsRaw := params
	if paramsRaw == nil {
		paramsRaw = map[string]any{}
	}
	req := map[string]any{"jsonrpc": "2.0", "id": c.next, "method": method, "params": paramsRaw}
	line, err := json.Marshal(req)
	if err != nil {
		return rpcResponse{}, fmt.Errorf("marshal request: %w", err)
	}
	if err := c.conn.SetDeadline(time.Now().Add(e2eRPCTimeout)); err != nil {
		return rpcResponse{}, fmt.Errorf("set deadline: %w", err)
	}
	if _, err := c.conn.Write(append(line, '\n')); err != nil {
		return rpcResponse{}, fmt.Errorf("write request: %w", err)
	}
	respLine, err := bufio.NewReader(c.conn).ReadString('\n')
	if err != nil {
		return rpcResponse{}, fmt.Errorf("read response: %w", err)
	}
	var envelope struct {
		JSONRPC string         `json:"jsonrpc"`
		ID      int64          `json:"id"`
		Result  map[string]any `json:"result"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(respLine)), &envelope); err != nil {
		return rpcResponse{}, fmt.Errorf("unmarshal response %q: %w", strings.TrimSpace(respLine), err)
	}
	if envelope.ID != c.next {
		return rpcResponse{}, fmt.Errorf("response id %d does not match request id %d", envelope.ID, c.next)
	}
	out := rpcResponse{result: envelope.Result}
	if envelope.Error != nil {
		out.err = &rpcError{code: envelope.Error.Code, message: envelope.Error.Message}
	}
	return out, nil
}

// copyTree copies one directory tree (files and subdirectories only).
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("read fixture dir %s: %v", src, err)
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatalf("create dir %s: %v", dst, err)
	}
	for _, e := range entries {
		s := filepath.Join(src, e.Name())
		d := filepath.Join(dst, e.Name())
		if e.IsDir() {
			copyTree(t, s, d)
			continue
		}
		data, err := os.ReadFile(s)
		if err != nil {
			t.Fatalf("read fixture file %s: %v", s, err)
		}
		if err := os.WriteFile(d, data, 0o644); err != nil {
			t.Fatalf("write fixture copy %s: %v", d, err)
		}
	}
}

// logTail returns the last lines of the server log for failure diagnostics.
func logTail(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("(server log %s unreadable: %v)", path, err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > e2eLogTailLines {
		lines = lines[len(lines)-e2eLogTailLines:]
	}
	return "server log tail:\n" + strings.Join(lines, "\n")
}

// seedArtifact writes one artifact file under the artifacts root
// (<artifactsRoot>/<code>/docs/, the same layout the dispatch write-back and
// the gates resolve rel_path against) and inserts the matching artifacts row
// through a direct SQLite handle. It returns the file's sha256 (the hash gate
// bindings must match).
func seedArtifact(t *testing.T, db *store.Store, cfgRoot, code, projectID, stage, fileName, content string) string {
	t.Helper()
	dir := filepath.Join(cfgRoot, code, "docs")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create artifact dir %s: %v", dir, err)
	}
	path := filepath.Join(dir, fileName)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write artifact %s: %v", path, err)
	}
	sum := sha256.Sum256([]byte(content))
	sha := hex.EncodeToString(sum[:])
	relPath := filepath.ToSlash(filepath.Join(code, "docs", fileName))
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := db.DB().Exec(
		"INSERT INTO artifacts (id, project_id, stage, rel_path, sha256, size, media_type, classification, created_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		"art-"+hex.EncodeToString(sum[:4])+"-"+stage, projectID, stage, relPath, sha, len(content), "text/markdown", "internal", now,
	)
	if err != nil {
		t.Fatalf("insert artifact row stage=%s file=%s: %v", stage, fileName, err)
	}
	return sha
}

// seedReviewPass inserts one passing review_results row through a direct
// SQLite handle (the gate only reads the row; seeding directly keeps the
// e2e independent of the rpc review.submit independence check).
func seedReviewPass(t *testing.T, db *store.Store, projectID, stage, artifact string) {
	t.Helper()
	_, err := db.DB().Exec(
		"INSERT INTO review_results (id, project_id, stage, artifact, verdict, reviewer_model_family, reviewed_hash) "+
			"VALUES (?, ?, ?, ?, ?, ?, NULL)",
		"rev-e2e-"+stage, projectID, stage, artifact, "pass", "glm-external",
	)
	if err != nil {
		t.Fatalf("insert review_results stage=%s artifact=%s: %v", stage, artifact, err)
	}
}

// openStageState reads the open stage run's stage and state directly from
// SQLite (the blocked overlay is not exposed over rpc).
func openStageState(t *testing.T, db *store.Store, projectID string) (string, string) {
	t.Helper()
	var stage, state string
	err := db.DB().QueryRow(
		"SELECT stage, state FROM stage_runs WHERE project_id = ? AND finished_at IS NULL ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&stage, &state)
	if err != nil {
		t.Fatalf("read open stage run project=%s: %v", projectID, err)
	}
	return stage, state
}

var (
	e2eBinaryOnce sync.Once
	e2eBinaryDir  string
	e2eBinaryPath string
	e2eBinaryErr  error
)

func TestMain(m *testing.M) {
	// macOS can hold the first execution of a newly written unsigned binary
	// in dyld for more than ten seconds. Warm the immutable test binary once
	// before readiness assertions; --version performs no business operation.
	if err := buildE2EBinary(); err != nil {
		panic(err)
	}
	warm := exec.Command(e2eBinaryPath, "--version")
	if out, err := warm.CombinedOutput(); err != nil {
		panic(fmt.Sprintf("warm test binary: %v\n%s", err, out))
	}
	code := m.Run()
	if e2eBinaryDir != "" {
		_ = os.RemoveAll(e2eBinaryDir)
	}
	os.Exit(code)
}

func buildE2EBinary() error {
	e2eBinaryOnce.Do(func() {
		_, thisFile, _, ok := runtime.Caller(0)
		if !ok {
			e2eBinaryErr = fmt.Errorf("locate test file via runtime.Caller")
			return
		}
		var err error
		e2eBinaryDir, err = os.MkdirTemp("", "factory-ai-e2e-bin-")
		if err != nil {
			e2eBinaryErr = fmt.Errorf("create binary temp dir: %w", err)
			return
		}
		e2eBinaryPath = filepath.Join(e2eBinaryDir, "factory-ai-e2e")
		cmd := exec.Command("go", "build", "-o", e2eBinaryPath, ".")
		cmd.Dir = filepath.Dir(thisFile)
		cmd.Env = os.Environ()
		if out, err := cmd.CombinedOutput(); err != nil {
			e2eBinaryErr = fmt.Errorf("build binary: %w\n%s", err, out)
		}
	})
	return e2eBinaryErr
}

func buildBinary(t *testing.T) string {
	t.Helper()
	if err := buildE2EBinary(); err != nil {
		t.Fatal(err)
	}
	return e2eBinaryPath
}

// spawnServer starts one factory-ai process against the given roots, wires the
// kill-on-cleanup guard, and returns the command, its exit-notification
// channel, and a failf that dumps the server log tail on failure.
func spawnServer(t *testing.T, bin, dataDir, cfgRoot, sockPath, studioSock, logPath string) (*exec.Cmd, chan error, func(string, ...any)) {
	t.Helper()
	cmd := exec.Command(bin, "--dir", dataDir, "--config-root", cfgRoot,
		"--socket", sockPath, "--studio-sock", studioSock,
		// Ephemeral loopback port: the TCP control plane (issue #27) must
		// never collide with a live daemon or a parallel e2e run.
		"--http-addr", "127.0.0.1:0")
	cmd.Env = os.Environ()
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("create server log %s: %v", logPath, err)
	}
	t.Cleanup(func() { _ = logFile.Close() })
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	exited := make(chan error, 1)
	var procExited atomic.Bool
	go func() {
		err := cmd.Wait()
		procExited.Store(true)
		exited <- err
	}()
	t.Cleanup(func() {
		if procExited.Load() {
			return
		}
		_ = cmd.Process.Kill()
		select {
		case <-exited:
		case <-time.After(e2eShutdownWait):
			t.Errorf("server did not exit after cleanup kill")
		}
	})
	failf := func(format string, args ...any) {
		state, _ := exec.Command("ps", "-p", fmt.Sprint(cmd.Process.Pid), "-o", "pid,ppid,etime,time,%cpu,%mem,stat,command").CombinedOutput()
		t.Fatalf("%s\n%s\nprocess state:\n%s", fmt.Sprintf(format, args...), logTail(t, logPath), state)
	}
	return cmd, exited, failf
}

// prepareConfigRoot copies the valid config fixture into a temp config root
// and adds the ai-template skeleton plus one pre-seeded ai-0001 project dir
// (project.create must allocate ai-0002 = scan max + 1).
func prepareConfigRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate test file via runtime.Caller")
	}
	moduleRoot := filepath.Dir(filepath.Dir(filepath.Dir(thisFile)))
	fixture := filepath.Join(moduleRoot, "internal", "config", "testdata", "valid")
	root := t.TempDir()
	copyTree(t, fixture, root)
	for _, sub := range []string{"ai-template/docs", "ai-template/deploy", e2eSeededCode} {
		if err := os.MkdirAll(filepath.Join(root, sub), 0o755); err != nil {
			t.Fatalf("create %s under config root: %v", sub, err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "ai-template", "docs", "skeleton.md"),
		[]byte("# Skeleton\n"), 0o644); err != nil {
		t.Fatalf("write template skeleton: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "ai-template", "deploy", "template.md"),
		[]byte("# Deploy template\n"), 0o644); err != nil {
		t.Fatalf("write deploy template: %v", err)
	}
	return root
}

// shortSocketDir creates a short-lived dir under /tmp for the UDS paths
// (darwin sun_path limit is 104 bytes; t.TempDir paths can exceed it).
func shortSocketDir(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("generate socket dir suffix: %v", err)
	}
	dir := "/tmp/bpe2e-" + hex.EncodeToString(buf)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create socket dir %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestE2E(t *testing.T) {
	bin := buildBinary(t)
	dataDir := t.TempDir()
	cfgRoot := prepareConfigRoot(t)
	sockDir := shortSocketDir(t)
	sockPath := filepath.Join(sockDir, "s.sock")
	studioSock := filepath.Join(sockDir, "studio.sock")
	logPath := filepath.Join(t.TempDir(), "server.log")
	cmd, exited, failf := spawnServer(t, bin, dataDir, cfgRoot, sockPath, studioSock, logPath)

	// Direct SQLite handle for seeding and ledger checks (separate from the
	// server's handle; WAL allows concurrent access).
	db, err := store.Open(filepath.Join(dataDir, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open direct sqlite handle: %v", err)
	}
	defer func() { _ = db.Close() }()

	// Wait for the server to be ready: poll dial until success, bounded.
	var conn net.Conn
	deadline := time.Now().Add(e2eDialTimeout)
	for {
		c, err := net.DialTimeout("unix", sockPath, time.Second)
		if err == nil {
			conn = c
			break
		}
		select {
		case err := <-exited:
			failf("server exited during startup wait: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			failf("server socket %s not reachable within %s: %v", sockPath, e2eDialTimeout, err)
		}
		time.Sleep(e2eDialPoll)
	}
	rpc := &e2eRPC{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.Close() })

	// rpc.hello: console skew guard binding.
	hello := rpc.call("rpc.hello", map[string]any{})
	if hello["name"] != e2eHelloName || hello["version"] != e2eHelloVersion {
		failf("rpc.hello binding mismatch: got %v, want name=%s version=%s", hello, e2eHelloName, e2eHelloVersion)
	}

	// lead.create: one new row.
	leadRes := rpc.call("lead.create", map[string]any{
		"source": "email", "external_ref": "e2e-001", "title": "E2E Lead",
		"raw": "E2E lead payload body", "attachments": map[string]string{
			"brief.txt": "attachment body",
		},
	})
	leadID, _ := leadRes["id"].(string)
	if leadID == "" || leadRes["created"] != true || leadRes["status"] != "intake" {
		failf("lead.create unexpected result: %v", leadRes)
	}
	if !strings.HasPrefix(leadID, "lead-") {
		failf("lead.create id %q lacks lead- prefix", leadID)
	}

	// project.create: code = scan max + 1 (ai-0001 pre-seeded, expect ai-0002).
	projRes := rpc.call("project.create", map[string]any{"lead_id": leadID})
	projectID, _ := projRes["id"].(string)
	if projectID == "" || projRes["code"] != e2eExpectedCode || projRes["status"] != "active" {
		failf("project.create unexpected result: %v (want code %s)", projRes, e2eExpectedCode)
	}
	if _, err := os.Stat(filepath.Join(cfgRoot, e2eExpectedCode, "docs")); err != nil {
		failf("project.create did not scaffold docs skeleton: %v", err)
	}

	// project.transition: no open run yet -> must start the first stage S0.
	res := rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S0", "reason": "e2e start",
	})
	if res["current_stage"] != "S0" || res["status"] != "active" {
		failf("transition into S0 unexpected result: %v", res)
	}

	// S0 has no gates: leaving S0 into S1 passes.
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S1", "reason": "e2e s0->s1",
	})
	if res["current_stage"] != "S1" {
		failf("transition S0->S1 unexpected result: %v", res)
	}

	// Negative: leave S1 into S2 without the quote artifact or approvals ->
	// gate G1 fails, error carries the gate reason, run gets the blocked
	// overlay (recorded via sm, never direct SQL).
	code, msg := rpc.callErr("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S2", "reason": "e2e negative",
	})
	if code != -32000 {
		t.Logf("negative transition error code=%d (server range expected)", code)
	}
	if !strings.Contains(msg, "blocked") || !strings.Contains(msg, "G1") {
		failf("negative transition error does not carry blocked+gate reason: code=%d message=%q", code, msg)
	}
	stage, state := openStageState(t, db, projectID)
	if stage != "S1" || state != "blocked" {
		failf("blocked overlay not applied: open run stage=%s state=%s (want S1 blocked)", stage, state)
	}

	// Seed S1 quote artifact + approvals via rpc, bound to the current hash.
	quoteHash := seedArtifact(t, db, cfgRoot, e2eExpectedCode, projectID, "S1", e2eQuoteFileName,
		"# Quote\n\nprice: 1 unit\n")
	apr1 := rpc.call("approval.request", map[string]any{
		"subject_type": "artifact", "subject_hash": quoteHash, "action": "quote-approve",
	})
	apr1ID, _ := apr1["id"].(float64)
	if apr1ID <= 0 {
		failf("approval.request quote-approve unexpected result: %v", apr1)
	}
	rpc.call("approval.decide", map[string]any{"id": apr1ID, "decision": "approve"})
	apr2 := rpc.call("approval.request", map[string]any{
		"subject_type": "artifact", "subject_hash": quoteHash, "action": "award",
	})
	apr2ID, _ := apr2["id"].(float64)
	if apr2ID <= 0 {
		failf("approval.request award unexpected result: %v", apr2)
	}
	rpc.call("approval.decide", map[string]any{"id": apr2ID, "decision": "approve"})
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S2", "reason": "e2e s1->s2 after seeds",
	})
	if res["current_stage"] != "S2" {
		failf("transition S1->S2 after seeds unexpected result: %v", res)
	}

	// S2 and S3 declare no gates: their transitions pass.
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S3", "reason": "e2e s2->s3",
	})
	if res["current_stage"] != "S3" {
		failf("transition S2->S3 unexpected result: %v", res)
	}
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S4", "reason": "e2e s3->s4",
	})
	if res["current_stage"] != "S4" {
		failf("transition S3->S4 unexpected result: %v", res)
	}

	// S4 carries G2 (review): seed artifact + passing review row, then leave S4.
	seedArtifact(t, db, cfgRoot, e2eExpectedCode, projectID, "S4", e2eReportFileName,
		"# Acceptance report\n\nverdict: pass\n")
	seedReviewPass(t, db, projectID, "S4", e2eReportFileName)
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "S5", "reason": "e2e s4->s5",
	})
	if res["current_stage"] != "S5" {
		failf("transition S4->S5 unexpected result: %v", res)
	}

	// S5 is the last stage: to_state archived closes out the project.
	res = rpc.call("project.transition", map[string]any{
		"project_id": projectID, "to_state": "archived", "reason": "e2e close",
	})
	if res["status"] != "archived" {
		failf("archive transition unexpected result: %v", res)
	}

	// audit.query over rpc returns the full project event chain in order.
	audit := rpc.call("audit.query", map[string]any{
		"entity": "project", "entity_id": projectID, "after_seq": 0, "limit": 100,
	})
	rows, _ := audit["events"].([]any)
	if len(rows) == 0 {
		failf("audit.query returned no events for project %s", projectID)
	}
	gotTypes := make([]string, 0, len(rows))
	for _, row := range rows {
		m, _ := row.(map[string]any)
		gotTypes = append(gotTypes, fmt.Sprint(m["type"]))
	}
	wantTypes := []string{
		"project.created",
		"stage.started",                    // S0
		"stage.completed", "stage.started", // S0 -> S1
		"gate.failed",                      // negative transition
		"stage.completed", "stage.started", // S1 -> S2 (seeds applied)
		"stage.completed", "stage.started", // S2 -> S3
		"stage.completed", "stage.started", // S3 -> S4
		"stage.completed", "stage.started", // S4 -> S5 (G2 review seeded)
		"stage.completed", // S5 closed on archive
		"retro.recorded",  // M3a: archive retro written inside the archive tx
		"project.archived",
	}
	if strings.Join(gotTypes, ",") != strings.Join(wantTypes, ",") {
		failf("audit.query chain mismatch:\n got %v\nwant %v", gotTypes, wantTypes)
	}

	// events.Verify on the direct sqlite handle: the whole chain must hold.
	if err := events.New(db.DB()).Verify(); err != nil {
		failf("events.Verify failed: %v", err)
	}

	// Graceful shutdown: SIGTERM exits cleanly and removes the socket. The
	// rpc server handles connections serially, so the test closes its
	// connection first to let the serve loop reach Accept and observe the
	// closed listener.
	_ = conn.Close()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		failf("send SIGTERM to server: %v", err)
	}
	select {
	case err := <-exited:
		if err != nil {
			failf("server did not exit cleanly on SIGTERM: %v", err)
		}
	case <-time.After(e2eShutdownWait):
		_ = cmd.Process.Kill()
		failf("server did not exit within %s after SIGTERM", e2eShutdownWait)
	}
	if _, err := os.Stat(sockPath); !os.IsNotExist(err) {
		failf("socket %s still present after shutdown", sockPath)
	}
}

// TestE2EFreshDataDir proves direct invocation with a data dir whose whole
// parent chain is missing works end to end: main creates the data dir (and
// logs it) before store.Open, so the db opens and rpc.hello answers. Without
// that MkdirAll, store.Open fails with "unable to open database file" on a
// fresh --dir (start.sh's mkdir and t.TempDir previously masked this).
func TestE2EFreshDataDir(t *testing.T) {
	bin := buildBinary(t)
	dataDir := filepath.Join(t.TempDir(), "nested", "data")
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("data dir %s must not pre-exist: stat err=%v", dataDir, err)
	}
	cfgRoot := prepareConfigRoot(t)
	sockDir := shortSocketDir(t)
	sockPath := filepath.Join(sockDir, "s.sock")
	studioSock := filepath.Join(sockDir, "studio.sock")
	logPath := filepath.Join(t.TempDir(), "server.log")
	cmd, exited, failf := spawnServer(t, bin, dataDir, cfgRoot, sockPath, studioSock, logPath)

	// Wait for the server to be ready: poll dial until success, bounded.
	var conn net.Conn
	deadline := time.Now().Add(e2eDialTimeout)
	for {
		c, err := net.DialTimeout("unix", sockPath, time.Second)
		if err == nil {
			conn = c
			break
		}
		select {
		case err := <-exited:
			failf("server exited during startup wait: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			failf("server socket %s not reachable within %s: %v", sockPath, e2eDialTimeout, err)
		}
		time.Sleep(e2eDialPoll)
	}
	rpc := &e2eRPC{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.Close() })

	hello := rpc.call("rpc.hello", map[string]any{})
	if hello["name"] != e2eHelloName || hello["version"] != e2eHelloVersion {
		failf("rpc.hello binding mismatch: got %v, want name=%s version=%s", hello, e2eHelloName, e2eHelloVersion)
	}

	// The fresh data dir must now exist with the db inside: the fix under
	// test is main's MkdirAll before store.Open (the explicit --socket
	// override keeps openListener away from dataDir, so nothing else
	// creates it).
	if _, err := os.Stat(dataDir); err != nil {
		failf("fresh data dir %s was not created: %v", dataDir, err)
	}
	dbPath := filepath.Join(dataDir, dbFilename)
	if _, err := os.Stat(dbPath); err != nil {
		failf("db %s missing in fresh data dir: %v", dbPath, err)
	}
	logData, err := os.ReadFile(logPath)
	if err != nil {
		failf("read server log: %v", err)
	}
	if !strings.Contains(string(logData), "data dir ready dir="+dataDir) {
		failf("server log does not report data dir creation for %s", dataDir)
	}

	// Graceful shutdown on SIGTERM (close the client connection first; the
	// rpc server handles connections serially).
	_ = conn.Close()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		failf("send SIGTERM to server: %v", err)
	}
	select {
	case err := <-exited:
		if err != nil {
			failf("server did not exit cleanly on SIGTERM: %v", err)
		}
	case <-time.After(e2eShutdownWait):
		_ = cmd.Process.Kill()
		failf("server did not exit within %s after SIGTERM", e2eShutdownWait)
	}
}

// Load scenario constants (spec 19.1): three concurrent projects through
// S0-S5 with per-project budget caps. The stub spends 100 tokens per run,
// the heavy project 150: after five runs the heavy project sits at 750,
// over the 650 cap, so its S5 dispatch is the one mid-scenario cap trip.
const (
	loadCapPhase1  = 650
	loadCapPhase2  = 2000
	loadSpend      = 100
	loadHeavySpend = 150
	// stubStudioRunDelay holds each stub run_member so concurrently
	// dispatched runs provably overlap in flight.
	stubStudioRunDelay = 150 * time.Millisecond
)

// stubStudioDaemon is the hermetic agent-studio stand-in for the load
// scenario: it answers the exact studio RPC surface the dispatch service
// uses (loopback key issuance, auth.login, teams.register/add_task/
// run_member/run_usage) and records per-task token usage so the budget
// caps accumulate honestly through teams.run_usage. run_member holds each
// run briefly and tracks the in-flight peak so the test can prove real
// cross-project overlap. One project can be marked heavy to spend more per
// run, which is what makes the per-project cap trip on it alone.
type stubStudioDaemon struct {
	ln net.Listener

	mu        sync.Mutex
	heavyID   string
	usage     map[string][2]int
	inFlight  int
	maxFlight int
}

// startStubStudio listens on the given UDS path and serves the stub until
// the test cleans up.
func startStubStudio(t *testing.T, sockPath string) *stubStudioDaemon {
	t.Helper()
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("stub studio listen %s: %v", sockPath, err)
	}
	s := &stubStudioDaemon{ln: ln, usage: map[string][2]int{}}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serveConn(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *stubStudioDaemon) setHeavy(projectID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heavyID = projectID
}

// peakInFlight returns the maximal number of run_member calls that were in
// flight at the same moment (the concurrency proof).
func (s *stubStudioDaemon) peakInFlight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxFlight
}

// serveConn answers exactly one newline-framed JSON-RPC request per
// connection (the studioclient dials per call) and closes.
func (s *stubStudioDaemon) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil && strings.TrimSpace(line) == "" {
		return
	}
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params map[string]any  `json:"params"`
	}
	if err := json.Unmarshal([]byte(line), &req); err != nil {
		return
	}
	out, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": req.ID, "result": s.handle(req.Method, req.Params),
	})
	if err != nil {
		return
	}
	if _, err := conn.Write(append(out, '\n')); err != nil {
		return
	}
}

// handle maps one studio RPC method to its stub result. Unknown methods
// (readiness probes and friends) get an empty ok result — decode failures
// on that leg are logged by the caller and never fatal.
func (s *stubStudioDaemon) handle(method string, params map[string]any) map[string]any {
	switch method {
	case "apikey.loopback_create":
		return map[string]any{"status": "ok", "key_id": "k-stub", "key_secret": "stub-secret"}
	case "auth.login":
		return map[string]any{"jwt": "stub-jwt", "expires_at": time.Now().Add(time.Hour).Unix()}
	case "teams.register", "teams.add_task":
		return map[string]any{"status": "ok"}
	case "teams.run_member":
		taskID, _ := params["task_id"].(string)
		return s.runMember(taskID)
	case "teams.run_usage":
		taskID, _ := params["task_id"].(string)
		s.mu.Lock()
		defer s.mu.Unlock()
		split := s.usage[taskID]
		return map[string]any{"status": "ok", "usage": []map[string]any{{
			"attempt": 1, "status": "ok",
			"usage": map[string]int{"prompt_tokens": split[0], "completion_tokens": split[1]},
		}}}
	default:
		return map[string]any{}
	}
}

// runMember simulates one member run: brief in-flight hold, token spend
// recorded for the later run_usage fetch, ok result.
func (s *stubStudioDaemon) runMember(taskID string) map[string]any {
	s.mu.Lock()
	s.inFlight++
	if s.inFlight > s.maxFlight {
		s.maxFlight = s.inFlight
	}
	heavy := s.heavyID != "" && strings.HasPrefix(taskID, s.heavyID+"-")
	s.mu.Unlock()
	time.Sleep(stubStudioRunDelay)
	tokens := loadSpend
	if heavy {
		tokens = loadHeavySpend
	}
	prompt := tokens * 60 / 100
	s.mu.Lock()
	s.usage[taskID] = [2]int{prompt, tokens - prompt}
	s.inFlight--
	s.mu.Unlock()
	return map[string]any{
		"status": "ok",
		"result": map[string]any{
			"subagent_id": "sa-stub", "member": "stub", "status": "ok",
			"summary": "done for " + taskID, "tokens_spent": tokens,
		},
	}
}

// dialAndWait polls the server socket until it answers and returns a ready
// rpc client (shared by the e2e scenarios).
func dialAndWait(t *testing.T, sockPath string, exited chan error, failf func(string, ...any)) *e2eRPC {
	t.Helper()
	var conn net.Conn
	deadline := time.Now().Add(e2eDialTimeout)
	for {
		c, err := net.DialTimeout("unix", sockPath, time.Second)
		if err == nil {
			conn = c
			break
		}
		select {
		case err := <-exited:
			failf("server exited during startup wait: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			failf("server socket %s not reachable within %s: %v", sockPath, e2eDialTimeout, err)
		}
		time.Sleep(e2eDialPoll)
	}
	rpc := &e2eRPC{t: t, conn: conn}
	t.Cleanup(func() { _ = conn.Close() })
	return rpc
}

// writeBudgetYAML writes the per-project budget cap into the config root
// (phase 1 trips the cap, phase 2 is the operator's raise + restart).
func writeBudgetYAML(t *testing.T, cfgRoot string, perProject int) {
	t.Helper()
	body := fmt.Sprintf("per_project_tokens: %d\n", perProject)
	if err := os.WriteFile(filepath.Join(cfgRoot, "budget.yaml"), []byte(body), 0o644); err != nil {
		t.Fatalf("write budget.yaml: %v", err)
	}
}

// waitForLoad polls a condition with a bounded deadline; the load scenario
// waits on async run/cost/artifact legs this way instead of sleeping.
func waitForLoad(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestE2ELoadThreeProjects is the spec 19.1 light load verification: three
// projects created from the template run concurrently through every stage
// S0-S5 against a stub studio worker backend, with a per-project budget cap
// that trips on the heavy project alone (proving pause + project.resume
// mid-scenario via a cap raise + restart, the operator's own levers).
// Assertions: real in-flight overlap across projects, per-project cap
// enforcement with an exact refusal message, paused overlay semantics
// (advance fails closed, projects.status untouched, resume clears it), all
// three projects archive, runs/costs/artifacts rows never cross projects,
// and the full event chain replays verified.
func TestE2ELoadThreeProjects(t *testing.T) {
	bin := buildBinary(t)
	dataDir := t.TempDir()
	cfgRoot := prepareConfigRoot(t)

	// Hermetic privacy probe: the S0/S4/S5 workers are local-only, so the
	// config's local_endpoint must answer /models — point it at a stub HTTP
	// server instead of the shared gateway on 11432 (which may be down).
	modelsStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer modelsStub.Close()
	pipePath := filepath.Join(cfgRoot, "pipeline.yaml")
	pipeData, err := os.ReadFile(pipePath)
	if err != nil {
		t.Fatalf("read pipeline.yaml fixture: %v", err)
	}
	if err := os.WriteFile(pipePath, append(pipeData, []byte(fmt.Sprintf("local_endpoint: %s/v1\n", modelsStub.URL))...), 0o644); err != nil {
		t.Fatalf("append local_endpoint to pipeline.yaml: %v", err)
	}
	writeBudgetYAML(t, cfgRoot, loadCapPhase1)

	sockDir := shortSocketDir(t)
	studioSock := filepath.Join(sockDir, "studio.sock")
	studio := startStubStudio(t, studioSock)
	sockPath := filepath.Join(sockDir, "load.sock")
	cmd, exited, failf := spawnServer(t, bin, dataDir, cfgRoot, sockPath, studioSock, filepath.Join(t.TempDir(), "server1.log"))

	// Direct SQLite handle for seeding and ledger checks (separate from the
	// server's handle; WAL allows concurrent access). Kept open across the
	// mid-scenario restart.
	db, err := store.Open(filepath.Join(dataDir, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open direct sqlite handle: %v", err)
	}
	defer func() { _ = db.Close() }()

	rpc := dialAndWait(t, sockPath, exited, failf)
	hello := rpc.call("rpc.hello", map[string]any{})
	if hello["name"] != e2eHelloName || hello["version"] != e2eHelloVersion {
		failf("rpc.hello binding mismatch: got %v", hello)
	}

	// Create three projects from the template (codes ai-0002..ai-0004) and
	// start each at S0. The last one is the heavy spender whose cap trips.
	type loadProject struct {
		id, code string
	}
	projects := make([]loadProject, 0, 3)
	for i := 0; i < 3; i++ {
		lead := rpc.call("lead.create", map[string]any{
			"source": "email", "external_ref": fmt.Sprintf("load-%02d", i+1),
			"title": fmt.Sprintf("Load Project %d", i+1), "raw": "load scenario payload",
			"attachments": map[string]string{"brief.txt": "load brief body"},
		})
		leadID, _ := lead["id"].(string)
		proj := rpc.call("project.create", map[string]any{"lead_id": leadID})
		id, _ := proj["id"].(string)
		code, _ := proj["code"].(string)
		if id == "" || code == "" {
			failf("project.create unexpected result: %v", proj)
		}
		projects = append(projects, loadProject{id: id, code: code})
	}
	heavy := projects[len(projects)-1]
	studio.setHeavy(heavy.id)
	t.Logf("load projects: %+v (heavy %s)", projects, heavy.id)

	for _, p := range projects {
		rpc.call("project.transition", map[string]any{"project_id": p.id, "to_state": "S0", "reason": "load start"})
	}

	// Declared stage output counts in the fixture pipeline.yaml — the
	// write-back must have landed before the gate checks read them.
	stageOutputCounts := map[string]int{"S0": 1, "S1": 2, "S2": 1, "S3": 1, "S4": 1, "S5": 1}
	stages := []string{"S0", "S1", "S2", "S3", "S4", "S5"}

	for si, stage := range stages {
		// Dispatch the stage for every project that may run it (heavy skips
		// S5 here; its dispatch attempt is the budget trip below).
		dispatched := map[string]string{}
		for _, p := range projects {
			if p.id == heavy.id && stage == "S5" {
				continue
			}
			res := rpc.call("run.dispatch", map[string]any{"project_id": p.id, "stage": stage})
			rid, _ := res["run_id"].(string)
			if rid == "" || res["task_id"] != p.id+"-"+stage {
				failf("run.dispatch %s/%s unexpected result: %v", p.id, stage, res)
			}
			dispatched[p.id] = rid
		}

		// Cap trip (phase 1): heavy's five runs spent 750 tokens, over the
		// 650 cap, so its S5 dispatch is refused fail-closed and its open S5
		// overlay flips to paused — while the light projects dispatch the
		// same stage under the same cap without complaint.
		if stage == "S5" {
			code, msg := rpc.callErr("run.dispatch", map[string]any{"project_id": heavy.id, "stage": stage})
			if code != -32000 {
				failf("budget refusal code = %d, want -32000", code)
			}
			if want := "budget: project cap exceeded (spent 750 > cap 650)"; msg != want {
				failf("budget refusal message = %q, want %q", msg, want)
			}
			gotStage, state := openStageState(t, db, heavy.id)
			if gotStage != "S5" || state != "paused" {
				failf("cap trip overlay: open run stage=%s state=%s (want S5 paused)", gotStage, state)
			}
			var status string
			if err := db.DB().QueryRow("SELECT status FROM projects WHERE id = ?", heavy.id).Scan(&status); err != nil {
				failf("read heavy status: %v", err)
			}
			if status != "active" {
				failf("cap trip must leave projects.status active, got %q", status)
			}
		}

		// Wait for every dispatched run to land ok, its costs row to be
		// recorded (the budget ledger the caps read), and the declared
		// artifacts to be written back.
		for _, p := range projects {
			rid, ok := dispatched[p.id]
			if !ok {
				continue
			}
			waitForLoad(t, fmt.Sprintf("run %s ok", rid), func() bool {
				var status string
				return db.DB().QueryRow("SELECT status FROM runs WHERE id = ?", rid).Scan(&status) == nil && status == "ok"
			})
			waitForLoad(t, fmt.Sprintf("costs row %s/%s", p.id, stage), func() bool {
				var n int
				_ = db.DB().QueryRow("SELECT COUNT(*) FROM costs WHERE project_id = ? AND stage = ?", p.id, stage).Scan(&n)
				return n == 1
			})
			waitForLoad(t, fmt.Sprintf("artifacts %s/%s", p.id, stage), func() bool {
				var n int
				_ = db.DB().QueryRow("SELECT COUNT(*) FROM artifacts WHERE project_id = ? AND stage = ?", p.id, stage).Scan(&n)
				return n >= stageOutputCounts[stage]
			})
		}

		// Gate seeds before leaving the stage: S1 carries G1/G1b (approvals
		// bound to the seeded quote artifact, one per project so the hashes
		// never cross); S4 carries G2 (a passing independent review over the
		// dispatched acceptance-report artifact, reviewer from another
		// model family than the producing valid worker).
		if stage == "S1" {
			for _, p := range projects {
				hash := seedArtifact(t, db, cfgRoot, p.code, p.id, "S1", e2eQuoteFileName,
					fmt.Sprintf("# Quote %s\n\nprice: 1 unit\n", p.code))
				apr := rpc.call("approval.request", map[string]any{
					"subject_type": "artifact", "subject_hash": hash, "action": "quote-approve",
				})
				aprID, _ := apr["id"].(float64)
				rpc.call("approval.decide", map[string]any{"id": aprID, "decision": "approve"})
				apr2 := rpc.call("approval.request", map[string]any{
					"subject_type": "artifact", "subject_hash": hash, "action": "award",
				})
				apr2ID, _ := apr2["id"].(float64)
				rpc.call("approval.decide", map[string]any{"id": apr2ID, "decision": "approve"})
			}
		}
		if stage == "S4" {
			for _, p := range projects {
				rpc.call("review.submit", map[string]any{
					"project_id": p.id, "stage": "S4", "artifact": "acceptance-report",
					"verdict": "pass", "reviewer": "prd",
				})
			}
		}

		// Advance every project that may advance (heavy is paused after its
		// S5 refusal and closes out in phase 2).
		next := "archived"
		if si+1 < len(stages) {
			next = stages[si+1]
		}
		for _, p := range projects {
			if p.id == heavy.id && next == "archived" {
				continue
			}
			rpc.call("project.transition", map[string]any{
				"project_id": p.id, "to_state": next, "reason": "load " + stage + "->" + next,
			})
		}
	}

	// Paused overlay semantics: leaving S5 fails closed while paused (the
	// run must be resumed first), and resume on an already-archived project
	// is refused too.
	rpc.callErr("project.transition", map[string]any{
		"project_id": heavy.id, "to_state": "archived", "reason": "load must fail while paused",
	})
	light := projects[0]
	rpc.callErr("project.resume", map[string]any{"project_id": light.id})

	// Operator resume clears the overlay only (stage reported back to
	// running); the next dispatch stays operator-triggered.
	res := rpc.call("project.resume", map[string]any{"project_id": heavy.id})
	if res["stage"] != "S5" || res["state"] != "running" {
		failf("project.resume unexpected result: %v (want stage S5 state running)", res)
	}

	// Mid-scenario restart with the raised cap — the operator's lever, since
	// the daemon loads budget.yaml once at startup.
	_ = rpc.conn.Close()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		failf("send SIGTERM to server: %v", err)
	}
	select {
	case err := <-exited:
		if err != nil {
			failf("server did not exit cleanly on SIGTERM: %v", err)
		}
	case <-time.After(e2eShutdownWait):
		_ = cmd.Process.Kill()
		failf("server did not exit within %s after SIGTERM", e2eShutdownWait)
	}
	writeBudgetYAML(t, cfgRoot, loadCapPhase2)
	cmd2, exited2, failf2 := spawnServer(t, bin, dataDir, cfgRoot, sockPath, studioSock, filepath.Join(t.TempDir(), "server2.log"))
	rpc2 := dialAndWait(t, sockPath, exited2, failf2)

	// Heavy project closes out under the raised cap: dispatch S5, archive.
	res2 := rpc2.call("run.dispatch", map[string]any{"project_id": heavy.id, "stage": "S5"})
	runID, _ := res2["run_id"].(string)
	waitForLoad(t, fmt.Sprintf("heavy run %s ok", runID), func() bool {
		var status string
		return db.DB().QueryRow("SELECT status FROM runs WHERE id = ?", runID).Scan(&status) == nil && status == "ok"
	})
	// Same async-leg waits the in-loop pattern uses: the write-back's costs
	// row and artifact.recorded events land after the run flips to ok, and
	// archiving before they land would end the chain on the wrong event.
	waitForLoad(t, fmt.Sprintf("heavy costs row S5 (%s)", heavy.id), func() bool {
		var n int
		_ = db.DB().QueryRow("SELECT COUNT(*) FROM costs WHERE project_id = ? AND stage = ?", heavy.id, "S5").Scan(&n)
		return n == 1
	})
	waitForLoad(t, fmt.Sprintf("heavy artifacts S5 (%s)", heavy.id), func() bool {
		var n int
		_ = db.DB().QueryRow("SELECT COUNT(*) FROM artifacts WHERE project_id = ? AND stage = ?", heavy.id, "S5").Scan(&n)
		return n >= stageOutputCounts["S5"]
	})
	rpc2.call("project.transition", map[string]any{
		"project_id": heavy.id, "to_state": "archived", "reason": "load close after cap raise",
	})

	// Final assertions: every project archived with exactly six ok runs.
	for _, p := range projects {
		var status string
		if err := db.DB().QueryRow("SELECT status FROM projects WHERE id = ?", p.id).Scan(&status); err != nil {
			failf("read status of %s: %v", p.id, err)
		}
		if status != "archived" {
			failf("project %s status = %q, want archived", p.id, status)
		}
		rows, err := db.DB().Query(
			"SELECT stage, task_id, status FROM runs WHERE project_id = ? ORDER BY rowid", p.id)
		if err != nil {
			failf("list runs of %s: %v", p.id, err)
		}
		seen := map[string]bool{}
		for rows.Next() {
			var stg, taskID, runStatus string
			if err := rows.Scan(&stg, &taskID, &runStatus); err != nil {
				failf("scan run row of %s: %v", p.id, err)
			}
			if taskID != p.id+"-"+stg {
				failf("runs row crosses projects: project %s owns task %s", p.id, taskID)
			}
			if runStatus != "ok" {
				failf("run %s/%s status = %q, want ok", p.id, stg, runStatus)
			}
			if seen[stg] {
				failf("project %s has two runs rows for stage %s", p.id, stg)
			}
			seen[stg] = true
		}
		rows.Close()
		if len(seen) != len(stages) {
			failf("project %s has %d run stages, want %d (%v)", p.id, len(seen), len(stages), seen)
		}
	}

	// Costs rows never cross projects and the caps' ledger sums are exact:
	// lights 6x100, heavy 6x150 (the refused dispatch left no row). task_ref
	// isolation is asserted too: every row's task_ref must be this project's
	// own task id <project>-<stage>, not a task borrowed from another
	// project's run.
	for _, p := range projects {
		wantTokens := 6 * loadSpend
		if p.id == heavy.id {
			wantTokens = 6 * loadHeavySpend
		}
		var n int
		var sum int64
		if err := db.DB().QueryRow(
			"SELECT COUNT(*), COALESCE(SUM(tokens_in + tokens_out), 0) FROM costs WHERE project_id = ?", p.id,
		).Scan(&n, &sum); err != nil {
			failf("sum costs of %s: %v", p.id, err)
		}
		if n != 6 {
			failf("project %s has %d costs rows, want 6", p.id, n)
		}
		if sum != int64(wantTokens) {
			failf("project %s costs sum = %d, want %d", p.id, sum, wantTokens)
		}
		refRows, err := db.DB().Query("SELECT stage, task_ref FROM costs WHERE project_id = ?", p.id)
		if err != nil {
			failf("list costs task_ref of %s: %v", p.id, err)
		}
		for refRows.Next() {
			var stg, taskRef string
			if err := refRows.Scan(&stg, &taskRef); err != nil {
				failf("scan costs row of %s: %v", p.id, err)
			}
			if taskRef != p.id+"-"+stg {
				failf("costs row crosses projects: project %s stage %s has task_ref %q, want %q",
					p.id, stg, taskRef, p.id+"-"+stg)
			}
		}
		refRows.Close()
	}

	// Artifact rows never cross projects: each rel_path lives under the
	// owning project's own code directory.
	codeOf := map[string]string{}
	for _, p := range projects {
		codeOf[p.id] = p.code
	}
	artRows, err := db.DB().Query("SELECT project_id, rel_path FROM artifacts")
	if err != nil {
		failf("list artifacts: %v", err)
	}
	artCount := 0
	for artRows.Next() {
		var projectID, relPath string
		if err := artRows.Scan(&projectID, &relPath); err != nil {
			failf("scan artifact row: %v", err)
		}
		artCount++
		if !strings.HasPrefix(relPath, codeOf[projectID]+"/") {
			failf("artifact row crosses projects: project %s (code %s) owns rel_path %s", projectID, codeOf[projectID], relPath)
		}
	}
	artRows.Close()
	if artCount == 0 {
		failf("no artifact rows recorded by the write-back")
	}

	// Per-project event chains: created -> archived, the heavy chain carries
	// the budget pause/resume pair with the cap reason, the light chains
	// carry neither, and the whole log replays verified.
	for _, p := range projects {
		audit := rpc2.call("audit.query", map[string]any{
			"entity": "project", "entity_id": p.id, "after_seq": 0, "limit": 200,
		})
		evs, _ := audit["events"].([]any)
		if len(evs) == 0 {
			failf("audit.query returned no events for %s", p.id)
		}
		first, _ := evs[0].(map[string]any)
		last, _ := evs[len(evs)-1].(map[string]any)
		if first["type"] != "project.created" {
			failf("chain of %s starts with %v, want project.created", p.id, first["type"])
		}
		if last["type"] != "project.archived" {
			failf("chain of %s ends with %v, want project.archived", p.id, last["type"])
		}
		paused, resumed := false, false
		for _, row := range evs {
			m, _ := row.(map[string]any)
			switch m["type"] {
			case "stage.paused":
				paused = true
				payload, _ := m["payload"].(map[string]any)
				reason, _ := payload["reason"].(string)
				if !strings.HasPrefix(reason, "budget: ") {
					failf("stage.paused reason = %q, want budget prefix", reason)
				}
			case "stage.resumed":
				resumed = true
			}
		}
		if p.id == heavy.id {
			if !paused || !resumed {
				failf("heavy chain must carry stage.paused + stage.resumed (paused=%t resumed=%t)", paused, resumed)
			}
		} else if paused || resumed {
			failf("light chain of %s must not carry pause events", p.id)
		}
	}
	if err := events.New(db.DB()).Verify(); err != nil {
		failf("events.Verify failed: %v", err)
	}

	// Concurrency proof: the stub saw member runs actually overlap across
	// projects instead of serializing.
	if peak := studio.peakInFlight(); peak < 2 {
		failf("run_member never overlapped across projects (peak in-flight %d, want >= 2)", peak)
	}

	// Graceful shutdown of the second server.
	_ = rpc2.conn.Close()
	if err := cmd2.Process.Signal(syscall.SIGTERM); err != nil {
		failf("send SIGTERM to server: %v", err)
	}
	select {
	case err := <-exited2:
		if err != nil {
			failf("server did not exit cleanly on SIGTERM: %v", err)
		}
	case <-time.After(e2eShutdownWait):
		_ = cmd2.Process.Kill()
		failf("server did not exit within %s after SIGTERM", e2eShutdownWait)
	}
}
