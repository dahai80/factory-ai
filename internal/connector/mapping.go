package connector

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Listing is one contract-server listing (GET /listings shape, see the M2
// task 9 report for the derived endpoint conventions): a freelance job post
// with budget, categories, and buyer.
type Listing struct {
	ID          string   `json:"id"`
	Title       string   `json:"title"`
	Description string   `json:"description"`
	Budget      Budget   `json:"budget"`
	Categories  []string `json:"categories"`
	Buyer       string   `json:"buyer"`
	URL         string   `json:"url"`
	CreatedAt   string   `json:"created_at"`
}

// Budget is the listing budget range in the listing currency.
type Budget struct {
	Min      float64 `json:"min"`
	Max      float64 `json:"max"`
	Currency string  `json:"currency"`
}

// Message is one contract-server message (GET /messages shape): a buyer
// message threaded to a listing.
type Message struct {
	ID        string `json:"id"`
	ListingID string `json:"listing_id"`
	From      string `json:"from"`
	Subject   string `json:"subject"`
	Body      string `json:"body"`
	CreatedAt string `json:"created_at"`
}

// MappedLead is the normalized lead contract front (design spec section 10):
// source=platform, external_ref = the platform entity id, title = listing
// title or message subject, raw = the full fixture payload stored once in
// the artifact tree via lead.Create.
type MappedLead struct {
	ExternalRef string
	Title       string
	Raw         []byte
}

// listingPayload and messagePayload are the raw-store wrappers: the kind
// tag tells downstream readers which entity the payload carries.
type listingPayload struct {
	Kind    string  `json:"kind"`
	Listing Listing `json:"listing"`
}

type messagePayload struct {
	Kind    string  `json:"kind"`
	Message Message `json:"message"`
}

// ListingToLead maps one listing onto the lead contract. Fail-closed on a
// missing id or title: the id is the dedup key half, and the lead title
// comes from the listing title (report red-line: titles never carry raw
// prose into the weekly report).
func ListingToLead(l Listing) (MappedLead, error) {
	ref := strings.TrimSpace(l.ID)
	if ref == "" {
		return MappedLead{}, fmt.Errorf("platform listing has an empty id")
	}
	title := strings.TrimSpace(l.Title)
	if title == "" {
		return MappedLead{}, fmt.Errorf("platform listing %s has an empty title", ref)
	}
	raw, err := json.Marshal(listingPayload{Kind: "listing", Listing: l})
	if err != nil {
		return MappedLead{}, fmt.Errorf("platform listing %s: marshal raw payload: %w", ref, err)
	}
	return MappedLead{ExternalRef: ref, Title: title, Raw: raw}, nil
}

// MessageToLead maps one message onto the lead contract. The id is
// required; a subject-less message derives its title from the id so the
// lead title column stays non-empty.
func MessageToLead(m Message) (MappedLead, error) {
	ref := strings.TrimSpace(m.ID)
	if ref == "" {
		return MappedLead{}, fmt.Errorf("platform message has an empty id")
	}
	title := strings.TrimSpace(m.Subject)
	if title == "" {
		title = "platform message " + ref
	}
	raw, err := json.Marshal(messagePayload{Kind: "message", Message: m})
	if err != nil {
		return MappedLead{}, fmt.Errorf("platform message %s: marshal raw payload: %w", ref, err)
	}
	return MappedLead{ExternalRef: ref, Title: title, Raw: raw}, nil
}
