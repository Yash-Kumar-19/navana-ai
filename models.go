package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Event represents a webhook event from an external partner.
type Event struct {
	Source      string                 `json:"source"`
	EventID     string                 `json:"event_id"`
	EventType   string                 `json:"event_type"`
	OccurredAt  string                 `json:"occurred_at"`
	Payload     map[string]interface{} `json:"payload"`
	ReceivedAt  time.Time              `json:"received_at"`
	ContentHash string                 `json:"content_hash"`
	Status      string                 `json:"status"` // "stored" or "conflict"
}

// ComputeHash returns SHA256 hash of the event content (excluding timestamps).
// Only the immutable content fields are hashed, not the ReceivedAt timestamp.
func (e *Event) ComputeHash() string {
	// Only hash the content-bearing fields, not server-side timestamps
	// This allows retries with identical content to be detected as duplicates
	content := struct {
		Source     string                 `json:"source"`
		EventID    string                 `json:"event_id"`
		EventType  string                 `json:"event_type"`
		OccurredAt string                 `json:"occurred_at"`
		Payload    map[string]interface{} `json:"payload"`
	}{
		Source:     e.Source,
		EventID:    e.EventID,
		EventType:  e.EventType,
		OccurredAt: e.OccurredAt,
		Payload:    e.Payload,
	}

	data, _ := json.Marshal(content)
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// EventResponse wraps the response sent back to clients.
type EventResponse struct {
	Status       string `json:"status"` // "created", "duplicate", or "conflict"
	Source       string `json:"source"`
	EventID      string `json:"event_id"`
	ContentHash  string `json:"content_hash"`
	Message      string `json:"message,omitempty"`
	ExistingHash string `json:"existing_hash,omitempty"`
}

// ErrorResponse represents an error response.
type ErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Code    string `json:"code,omitempty"`
}
