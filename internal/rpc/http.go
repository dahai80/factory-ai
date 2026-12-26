package rpc

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
)

// maxHTTPBody caps a single JSON-RPC request body (1 MiB). The UDS newline
// reader is inherently line-bounded; an HTTP surface must bound memory
// explicitly.
const maxHTTPBody = 1 << 20

// HTTPHandler adapts the JSON-RPC Service to the TCP HTTP control plane
// (settlement P7, issue #27): one JSON-RPC 2.0 request per POST body, one
// response per reply, identical method surface and numeric error codes as
// the UDS newline protocol. Only POST is accepted — anything else is 405 so
// a misrouted browser GET can never execute a method. JSON-RPC errors
// (parse, unknown method, invalid params) ride HTTP 200 with the error
// object: the numeric wire code is the fail-visible signal, matching UDS
// semantics exactly.
func HTTPHandler(s *Service) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "factory-ai control plane accepts POST (JSON-RPC 2.0) only", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxHTTPBody+1))
		if err != nil {
			log.Printf("rpc: http read body: %v", err)
			http.Error(w, "factory-ai: failed to read request body", http.StatusBadRequest)
			return
		}
		if len(body) > maxHTTPBody {
			log.Printf("rpc: http body too large: %d bytes", len(body))
			http.Error(w, "factory-ai: request body exceeds 1 MiB", http.StatusRequestEntityTooLarge)
			return
		}
		// Factory stage REST surface (issue #30): cowork factory_ring live
		// mode posts /v1/factory/stages/{stage}; everything else stays the
		// raw JSON-RPC plane. Both re-enter the same processLine path.
		if path := r.URL.Path; strings.HasPrefix(path, factoryStagePathPrefix) {
			handleFactoryStage(s, w, strings.TrimPrefix(path, factoryStagePathPrefix), body)
			return
		}
		resp := s.processLine(body)
		out, merr := json.Marshal(resp)
		if merr != nil {
			// Marshal of the response envelope cannot fail for handler
			// results; if it ever does, fail visibly and drop the reply.
			log.Printf("rpc: http marshal response: %v", merr)
			http.Error(w, "factory-ai: internal response encoding failure", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, werr := w.Write(out); werr != nil {
			log.Printf("rpc: http write response: %v", werr)
		}
	})
}

// ListenHTTP opens the TCP control-plane listener. The bind address must be
// loopback-only: the control plane carries the same authority as the UDS
// (no additional auth beyond host reachability) and must never be reachable
// off-host (issue #27). An empty host or a non-loopback IP is refused.
func ListenHTTP(addr string) (net.Listener, error) {
	if addr == "" {
		return nil, fmt.Errorf("rpc: http addr must not be empty")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("rpc: http addr %q: %w", addr, err)
	}
	if host == "" {
		return nil, fmt.Errorf("rpc: http addr %q must name a loopback host (empty host binds all interfaces)", addr)
	}
	if host != "localhost" {
		if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("rpc: http addr %q must be loopback (127.0.0.0/8 or ::1), got %q", addr, host)
		}
	}
	if strings.TrimSpace(port) == "" {
		return nil, fmt.Errorf("rpc: http addr %q must name a port", addr)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("rpc: listen tcp %s: %w", addr, err)
	}
	log.Printf("rpc: listening on tcp %s (loopback control plane)", addr)
	return ln, nil
}
