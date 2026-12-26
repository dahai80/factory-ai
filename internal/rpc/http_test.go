package rpc

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// httpTestService builds a minimal Service wired only with rpc.hello —
// enough to prove envelope passthrough, error-code parity, and transport
// guarding without any store dependency.
func httpTestService(t *testing.T) *Service {
	t.Helper()
	return New(nil, nil, nil, nil, nil, nil, nil, nil, "", "")
}

func TestHTTPHandlerPostRoundTrip(t *testing.T) {
	svc := httpTestService(t)
	srv := httptest.NewServer(HTTPHandler(svc))
	defer srv.Close()
	resp, err := http.Post(srv.URL, "application/json",
		bytes.NewBufferString(`{"jsonrpc":"2.0","id":7,"method":"rpc.hello","params":{}}`))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("json-rpc errors ride HTTP 200, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content type must be application/json, got %q", ct)
	}
	var env struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"result"`
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if env.Error != nil || env.Result.Name != "factory-ai" {
		t.Fatalf("rpc.hello round trip mismatch: %+v", env)
	}
	if string(env.ID) != "7" {
		t.Fatalf("id must round-trip untouched, got %s", env.ID)
	}
}

func TestHTTPHandlerErrorCodesParity(t *testing.T) {
	svc := httpTestService(t)
	srv := httptest.NewServer(HTTPHandler(svc))
	defer srv.Close()
	post := func(body string) map[string]any {
		resp, err := http.Post(srv.URL, "application/json", bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("json-rpc error must ride HTTP 200, got %d", resp.StatusCode)
		}
		var env map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return env
	}
	env := post(`{not json`)
	if e, ok := env["error"].(map[string]any); !ok || e["code"].(float64) != codeParse {
		t.Fatalf("parse error must surface codeParse, got %v", env)
	}
	env = post(`{"jsonrpc":"2.0","id":1,"method":"no.such.method","params":{}}`)
	if e, ok := env["error"].(map[string]any); !ok || e["code"].(float64) != codeMethodNF {
		t.Fatalf("unknown method must surface codeMethodNF, got %v", env)
	}
}

func TestHTTPHandlerRejectsNonPost(t *testing.T) {
	svc := httpTestService(t)
	srv := httptest.NewServer(HTTPHandler(svc))
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET must be refused with 405, got %d", resp.StatusCode)
	}
	if allow := resp.Header.Get("Allow"); allow != "POST" {
		t.Fatalf("405 must advertise Allow: POST, got %q", allow)
	}
}

func TestHTTPHandlerRejectsOversizedBody(t *testing.T) {
	svc := httpTestService(t)
	srv := httptest.NewServer(HTTPHandler(svc))
	defer srv.Close()
	big := bytes.Repeat([]byte(" "), maxHTTPBody+1)
	resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(big))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body must be refused with 413, got %d", resp.StatusCode)
	}
}

func TestListenHTTPRequiresLoopback(t *testing.T) {
	for _, bad := range []string{"", "0.0.0.0:11515", ":11515", "192.168.1.5:11515", "11515", "example.com:11515"} {
		if _, err := ListenHTTP(bad); err == nil {
			t.Fatalf("non-loopback addr %q must be refused", bad)
		}
	}
	for _, good := range []string{"127.0.0.1:0", "localhost:0", "[::1]:0"} {
		ln, err := ListenHTTP(good)
		if err != nil {
			t.Fatalf("loopback addr %q refused: %v", good, err)
		}
		ra, ok := ln.Addr().(*net.TCPAddr)
		if !ok || !ra.IP.IsLoopback() {
			ln.Close()
			t.Fatalf("addr %q must bind a loopback IP, got %v", good, ln.Addr())
		}
		ln.Close()
	}
}
