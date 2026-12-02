// Package sidecar is the email transport boundary for factory-ai: one stdio
// JSON-RPC process (Python, channel-bridge) that carries outbound email via
// the fusion-channel SMTP path (outbound.transmit) and inbound email polling
// via the fusion-channel IMAP adapter (lead ingestion). The process model
// mirrors the fusion-console harness sidecar: Go spawns the Python script,
// speaks newline-delimited JSON-RPC 2.0 over stdin/stdout, starts it on
// first use and respawns on the next use after a transport failure.
// Every caller must treat ErrSidecarUnavailable as the draft-mode /
// degraded signal: nothing was sent, nothing was polled.
package sidecar

import (
	"errors"
	"log"
)

// SendEmailRequest is one outbound email the transport should deliver. Body is
// the rendered plain-text message body; InReplyTo carries the threaded
// message id when the delivery answers an inbound lead email.
type SendEmailRequest struct {
	To        string
	Subject   string
	Body      string
	InReplyTo string
}

// SendEmailResponse is the transport receipt for one delivered email.
// MessageID is the sidecar-assigned RFC-5322 Message-ID.
type SendEmailResponse struct {
	MessageID string
}

// ErrSidecarUnavailable is the sentinel the transport returns when the send
// sidecar is not running, not reachable, or lacks credentials. Callers map it
// onto draft-mode fallback (sent=false, no receipt, no error to the caller).
var ErrSidecarUnavailable = errors.New("sidecar: email transport unavailable")

// Transport is the outbound email surface outbound.transmit consumes.
// The stub fails closed; the real Client spawns the sidecar process.
type Transport interface {
	SendEmail(req SendEmailRequest) (SendEmailResponse, error)
}

// Stub is the fail-closed placeholder transport: every call fails closed with
// ErrSidecarUnavailable so transmit always falls back to draft mode. Used
// when the channel-bridge sidecar cannot be wired (script missing).
type Stub struct{}

// NewStub returns the unavailable-transport stub.
func NewStub() *Stub {
	log.Printf("sidecar: stub transport registered, every send fails closed")
	return &Stub{}
}

// SendEmail always returns ErrSidecarUnavailable — nothing is ever sent.
func (s *Stub) SendEmail(req SendEmailRequest) (SendEmailResponse, error) {
	log.Printf("sidecar: sendemail refused (stub transport) to=%s subject=%q", req.To, req.Subject)
	return SendEmailResponse{}, ErrSidecarUnavailable
}
