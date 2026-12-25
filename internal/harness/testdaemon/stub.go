// Package testdaemon provides a stub fusion-harness UDS daemon for tests of
// the approvals P3 cutover: it speaks the gates.create/query/decide wire
// contract (newline-delimited JSON-RPC 2.0, STRING "gate_error" codes) with
// the real CAS semantics — the winner consumes the token, a double-decide
// loser gets a gate error. It is test scaffolding, NOT the real harness.
package testdaemon

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Stub is one running stub harness listening on a private UDS socket.
type Stub struct {
	SockPath string

	mu    sync.Mutex
	gates map[string]*gate
	ln    net.Listener
	wg    sync.WaitGroup
	done  chan struct{}
	once  sync.Once
}

type gate struct {
	state     string
	casToken  string
	decidedBy string
}

// Start boots the stub on a fresh socket. The socket lives directly under
// /tmp (NOT the caller's per-test temp dir): macOS caps sun_path at 104
// chars and test dirs overflow it.
func Start(tempDir string) (*Stub, error) {
	_ = tempDir
	sock := filepath.Join("/tmp", fmt.Sprintf("fharness-stub-%d-%d.sock", os.Getpid(), time.Now().UnixNano()))
	ln, err := net.Listen("unix", sock)
	if err != nil {
		return nil, err
	}
	s := &Stub{
		SockPath: sock,
		gates:    map[string]*gate{},
		ln:       ln,
		done:     make(chan struct{}),
	}
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

// Close stops the listener and drains connections. Idempotent.
func (s *Stub) Close() {
	s.once.Do(func() {
		_ = s.ln.Close()
		close(s.done)
		s.wg.Wait()
		_ = os.Remove(s.SockPath)
	})
}

func (s *Stub) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer conn.Close()
			for {
				line, err := bufio.NewReader(conn).ReadString('\n')
				if err != nil {
					return
				}
				if _, err := conn.Write(append(s.handle(line), '\n')); err != nil {
					return
				}
			}
		}()
	}
}

func (s *Stub) handle(line string) []byte {
	var req struct {
		ID     int             `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal([]byte(line), &req); err != nil {
		return errResp(req.ID, "invalid_request", "bad frame")
	}
	var params map[string]any
	_ = json.Unmarshal(req.Params, &params)
	switch req.Method {
	case "gates.create":
		ref := strings.TrimSpace(str(params["ref"]))
		if strings.TrimSpace(str(params["gate_type"])) == "" || ref == "" {
			return errResp(req.ID, "gate_error", "gate_type is required")
		}
		gateID, token := "gate_"+randHex(16), "cgt_"+randHex(16)
		s.mu.Lock()
		s.gates[gateID] = &gate{state: "pending", casToken: token}
		s.mu.Unlock()
		return okResp(req.ID, map[string]any{"gate_id": gateID, "cas_token": token})
	case "gates.query":
		gateID := str(params["gate_id"])
		s.mu.Lock()
		g, ok := s.gates[gateID]
		s.mu.Unlock()
		if !ok {
			return errResp(req.ID, "gate_error", fmt.Sprintf("unknown gate %s", gateID))
		}
		return okResp(req.ID, map[string]any{"gate_id": gateID, "state": g.state, "decided_by": g.decidedBy})
	case "gates.decide":
		gateID := str(params["gate_id"])
		decision, actor, token := str(params["decision"]), strings.TrimSpace(str(params["actor"])), str(params["cas_token"])
		if actor == "" {
			return errResp(req.ID, "gate_error", "actor is required")
		}
		if decision != "approved" && decision != "rejected" {
			return errResp(req.ID, "gate_error", "decision must be one of approved, rejected")
		}
		s.mu.Lock()
		g, ok := s.gates[gateID]
		if !ok {
			s.mu.Unlock()
			return errResp(req.ID, "gate_error", fmt.Sprintf("unknown gate %s", gateID))
		}
		if g.state != "pending" {
			s.mu.Unlock()
			return errResp(req.ID, "gate_error", fmt.Sprintf("gate %s already %s (CAS rejected)", gateID, g.state))
		}
		if token == "" || token != g.casToken {
			s.mu.Unlock()
			return errResp(req.ID, "gate_error", fmt.Sprintf("CAS token mismatch on gate %s", gateID))
		}
		g.state, g.decidedBy, g.casToken = decision, actor, ""
		s.mu.Unlock()
		return okResp(req.ID, map[string]any{"gate_id": gateID, "state": decision, "decided_by": actor})
	default:
		return errResp(req.ID, "method_not_found", fmt.Sprintf("unknown method %q", req.Method))
	}
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func randHex(n int) string {
	buf := make([]byte, n/2)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func okResp(id int, result any) []byte {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	return b
}

func errResp(id int, code, msg string) []byte {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": id,
		"error": map[string]any{"code": code, "message": msg},
	})
	return b
}
