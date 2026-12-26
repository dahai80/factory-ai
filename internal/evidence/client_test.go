package evidence

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeEvidenceServer answers evidence.* methods from a static handler map.
type fakeEvidenceServer struct {
	listener net.Listener
	paths    chan string
	last     map[string]json.RawMessage
}

func startFakeEvidenceServer(t *testing.T, handler func(method string, params json.RawMessage) (any, *int)) *fakeEvidenceServer {
	t.Helper()
	// macOS caps sun_path at 104 bytes; t.TempDir() paths are too deep, so
	// bind a short socket directly under the temp root and clean it up.
	dir, err := os.MkdirTemp("", "fev")
	if err != nil {
		t.Fatalf("fake evidence dir: %v", err)
	}
	sock := filepath.Join(dir, "s")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("fake evidence listen: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	f := &fakeEvidenceServer{listener: l, paths: make(chan string, 16), last: map[string]json.RawMessage{}}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				line, err := bufio.NewReader(c).ReadString('\n')
				if err != nil {
					return
				}
				var req struct {
					ID     int             `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if json.Unmarshal([]byte(line), &req) != nil {
					return
				}
				f.paths <- req.Method
				f.last[req.Method] = req.Params
				result, ecode := handler(req.Method, req.Params)
				resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
				if ecode != nil {
					resp["error"] = map[string]any{"code": *ecode, "message": "fake failure"}
				} else {
					resp["result"] = result
				}
				out, _ := json.Marshal(resp)
				c.Write(append(out, '\n'))
			}(conn)
		}
	}()
	t.Cleanup(func() { l.Close() })
	return f
}

func tokenFile(t *testing.T, value string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ev.token")
	if err := os.WriteFile(p, []byte(value), 0o600); err != nil {
		t.Fatalf("token file: %v", err)
	}
	return p
}

func TestRemotePublishReturnsRefParity(t *testing.T) {
	content := []byte("evidence-payload")
	sum := sha256.Sum256(content)
	declared := hex.EncodeToString(sum[:])
	srv := startFakeEvidenceServer(t, func(method string, params json.RawMessage) (any, *int) {
		return map[string]any{"digest": declared, "bytes": len(content)}, nil
	})
	remote := &RemoteStore{SockPath: srv.listener.Addr().String(), TokenFile: tokenFile(t, "secret")}
	ref, err := remote.Publish(context.Background(), EvidenceInput{
		TenantID: "t1", ExpectedSHA256: declared, Length: int64(len(content)),
		Content: strings.NewReader(string(content)), HoldRefs: []string{"g1:p42"},
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if ref != "sha256:"+declared {
		t.Fatalf("ref parity: got %q want sha256: prefix", ref)
	}
	var sent struct {
		Token          string   `json:"token"`
		TenantID       string   `json:"tenant_id"`
		ContentB64     string   `json:"content_b64"`
		ExpectedSHA256 string   `json:"expected_sha256"`
		ExpectedLength int64    `json:"expected_length"`
		HoldRefs       []string `json:"hold_refs"`
	}
	if err := json.Unmarshal(srv.last["evidence.publish_blob"], &sent); err != nil {
		t.Fatalf("params: %v", err)
	}
	if sent.Token != "secret" || sent.TenantID != "t1" || sent.ExpectedSHA256 != declared {
		t.Fatalf("wire params wrong: %+v", sent)
	}
	if sent.ExpectedLength != int64(len(content)) || len(sent.HoldRefs) != 1 || sent.HoldRefs[0] != "g1:p42" {
		t.Fatalf("wire params wrong: %+v", sent)
	}
	got, _ := base64.StdEncoding.DecodeString(sent.ContentB64)
	if string(got) != string(content) {
		t.Fatalf("content bytes mismatch")
	}
}

func TestRemotePublishRejectsDeclaredShaLocally(t *testing.T) {
	called := false
	srv := startFakeEvidenceServer(t, func(string, json.RawMessage) (any, *int) {
		called = true
		return map[string]any{"digest": "x", "bytes": 0}, nil
	})
	remote := &RemoteStore{SockPath: srv.listener.Addr().String(), TokenFile: tokenFile(t, "s")}
	_, err := remote.Publish(context.Background(), EvidenceInput{
		TenantID: "t1", ExpectedSHA256: strings.Repeat("0", 64), Length: 4,
		Content: strings.NewReader("abcd"),
	})
	if !errors.Is(err, ErrEvidenceCorrupt) {
		t.Fatalf("local declared-sha mismatch must fail corrupt, got %v", err)
	}
	if called {
		t.Fatalf("nothing must be shipped when the declared hash already mismatches")
	}
}

func TestRemotePublishMaps32003ToCorrupt(t *testing.T) {
	code := -32003
	srv := startFakeEvidenceServer(t, func(string, json.RawMessage) (any, *int) {
		return nil, &code
	})
	remote := &RemoteStore{SockPath: srv.listener.Addr().String(), TokenFile: tokenFile(t, "s")}
	content := []byte("payload")
	sum := sha256.Sum256(content)
	_, err := remote.Publish(context.Background(), EvidenceInput{
		TenantID: "t1", ExpectedSHA256: hex.EncodeToString(sum[:]), Length: int64(len(content)),
		Content: strings.NewReader(string(content)),
	})
	if !errors.Is(err, ErrEvidenceCorrupt) {
		t.Fatalf("-32003 must surface corrupt, got %v", err)
	}
}

func TestRemotePublishSurfacesAuthError(t *testing.T) {
	code := -32001
	srv := startFakeEvidenceServer(t, func(string, json.RawMessage) (any, *int) {
		return nil, &code
	})
	remote := &RemoteStore{SockPath: srv.listener.Addr().String(), TokenFile: tokenFile(t, "s")}
	content := []byte("payload")
	sum := sha256.Sum256(content)
	_, err := remote.Publish(context.Background(), EvidenceInput{
		TenantID: "t1", ExpectedSHA256: hex.EncodeToString(sum[:]), Length: int64(len(content)),
		Content: strings.NewReader(string(content)),
	})
	if err == nil || !strings.Contains(err.Error(), "evidence") {
		t.Fatalf("-32001 must fail visible mentioning evidence, got %v", err)
	}
}

func TestRemoteRecoverMapsTypedReport(t *testing.T) {
	srv := startFakeEvidenceServer(t, func(string, json.RawMessage) (any, *int) {
		return map[string]any{
			"removed_orphans":  []string{"aa"},
			"grace_kept":       []string{"bb"},
			"unrecorded_loss":  []string{"cc"},
			"incomplete_purge": []string{"dd"},
		}, nil
	})
	remote := &RemoteStore{SockPath: srv.listener.Addr().String(), TokenFile: tokenFile(t, "s")}
	report, err := remote.Recover(context.Background(), time.Now())
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if fmt.Sprint(report.RemovedOrphans) != "[aa]" || fmt.Sprint(report.GraceKept) != "[bb]" ||
		fmt.Sprint(report.UnrecordedLoss) != "[cc]" || fmt.Sprint(report.IncompletePurge) != "[dd]" {
		t.Fatalf("typed mapping wrong: %+v", report)
	}
}
