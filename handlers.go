package main

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/gorilla/mux"
)

// Handler wraps the event store and provides HTTP handlers for the API.
// It is responsible for request parsing, validation, and coordination with storage.
type Handler struct {
	store *EventStore
}

// NewHandler creates a new HTTP handler instance.
func NewHandler(store *EventStore) *Handler {
	return &Handler{store: store}
}

// PostEvent handles POST /v1/events requests.
//
// Expected JSON body:
//
//	{
//	  "source": "partner_a",
//	  "event_id": "evt_123",
//	  "event_type": "user.updated",
//	  "occurred_at": "2026-01-15T12:34:56Z",
//	  "payload": { "any": "json" }
//	}
//
// Responses:
//   - 201 Created: New event stored successfully
//   - 200 OK: Duplicate event (idempotent)
//   - 409 Conflict: Same ID but different content
//   - 400 Bad Request: Invalid input
//   - 415 Unsupported Media Type: Non-JSON content-type
//   - 500 Internal Server Error: Storage failure
func (h *Handler) PostEvent(w http.ResponseWriter, r *http.Request) {
	// Validate Content-Type
	if r.Header.Get("Content-Type") != "application/json" {
		respondJSON(w, http.StatusUnsupportedMediaType, ErrorResponse{
			Error:   "unsupported_media_type",
			Message: "Content-Type must be application/json",
			Code:    "CONTENT_TYPE_REQUIRED",
		})
		return
	}

	body, err := io.ReadAll(r.Body)
	defer r.Body.Close()

	// Parse JSON
	var event Event
	if err := json.Unmarshal(body, &event); err != nil {
		respondJSON(w, http.StatusBadRequest, ErrorResponse{
			Error:   "invalid_json",
			Message: "Failed to parse JSON: " + err.Error(),
			Code:    "PARSE_ERROR",
		})
		return
	}

	// Validate required fields
	if err := validateEvent(&event); err != nil {
		respondJSON(w, http.StatusBadRequest, ErrorResponse{
			Error:   "validation_error",
			Message: err.Error(),
			Code:    "VALIDATION_FAILED",
		})
		return
	}

	// Store the event
	response, err := h.store.StoreEvent(&event)
	if err != nil {
		// Determine status code based on error type
		statusCode := http.StatusInternalServerError
		if response != nil && response.Status == "conflict" {
			statusCode = http.StatusConflict
		}
		respondJSON(w, statusCode, response)
		return
	}

	// Determine response status code based on idempotency status
	statusCode := http.StatusCreated // 201 for new events
	if response.Status == "duplicate" {
		statusCode = http.StatusOK // 200 for exact duplicates (idempotent)
	}

	respondJSON(w, statusCode, response)
}

// GetEvent handles GET /v1/events/{source}/{event_id} requests.
//
// Responses:
//   - 200 OK: Event found
//   - 404 Not Found: Event does not exist
//   - 500 Internal Server Error: Storage failure
func (h *Handler) GetEvent(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	source := vars["source"]
	eventID := vars["event_id"]

	// Validate path parameters
	if source == "" || eventID == "" {
		respondJSON(w, http.StatusBadRequest, ErrorResponse{
			Error:   "invalid_path",
			Message: "source and event_id path parameters are required",
		})
		return
	}

	// Retrieve event from store
	event, err := h.store.GetEvent(source, eventID)
	if err != nil {
		respondJSON(w, http.StatusNotFound, ErrorResponse{
			Error:   "not_found",
			Message: "Event not found: source=" + source + " event_id=" + eventID,
			Code:    "EVENT_NOT_FOUND",
		})
		return
	}

	respondJSON(w, http.StatusOK, event)
}

// validateEvent checks that all required fields are present and valid.
func validateEvent(e *Event) error {
	// Check required fields
	if e.Source == "" {
		return &FieldError{Field: "source", Message: "required"}
	}
	if e.EventID == "" {
		return &FieldError{Field: "event_id", Message: "required"}
	}
	if e.EventType == "" {
		return &FieldError{Field: "event_type", Message: "required"}
	}
	if e.OccurredAt == "" {
		return &FieldError{Field: "occurred_at", Message: "required"}
	}
	if e.Payload == nil {
		return &FieldError{Field: "payload", Message: "required"}
	}

	// Validate timestamp format (RFC3339)
	if _, err := time.Parse(time.RFC3339, e.OccurredAt); err != nil {
		return &FieldError{Field: "occurred_at", Message: "must be RFC3339 format (e.g., 2026-01-15T12:34:56Z)"}
	}

	return nil
}

// FieldError represents a field-level validation error.
type FieldError struct {
	Field   string
	Message string
}

// Error implements the error interface.
func (e *FieldError) Error() string {
	return e.Field + ": " + e.Message
}

// respondJSON writes a JSON response with the given status code and data.
// Sets Content-Type header to application/json.
func respondJSON(w http.ResponseWriter, statusCode int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	encoder.Encode(data)
}
