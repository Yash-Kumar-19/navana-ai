package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// EventStore manages persistence of events to disk with idempotency guarantees.
// It uses in-memory indexing (for fast lookups) backed by atomic file-based storage.
// Uses per-key locking (fine-grained locks) to avoid contention: writes to different
// (source, event_id) pairs proceed concurrently without blocking each other.
//
// The index and keyMutexes map are protected separately:
//   - indexMu: protects the index map (read-only operations use RLock)
//   - keyMutexesMu: protects access to the keyMutexes map itself
//   - keyMutexes: individual sync.Mutex per key for write operations
//   - indexSaveMu: protects the index file write operation to prevent concurrent writes to disk
type EventStore struct {
	basePath       string
	indexMu        sync.RWMutex
	index          map[string]string     // key: "source:event_id", value: "content_hash"
	keyMutexesMu   sync.Mutex
	keyMutexes     map[string]*sync.Mutex // per-key locks for parallel writes
	indexSaveMu    sync.Mutex             // serializes index file writes
}

// NewEventStore initializes the event store.
// It creates the base directory and loads any existing index from disk.
// If this is the first run (no index file), it starts with an empty index.
func NewEventStore(basePath string) (*EventStore, error) {
	if err := os.MkdirAll(basePath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create base path: %w", err)
	}

	store := &EventStore{
		basePath:   basePath,
		index:      make(map[string]string),
		keyMutexes: make(map[string]*sync.Mutex),
	}

	// Load existing index from disk (if this is not the first run)
	if err := store.loadIndex(); err != nil {
		// If index doesn't exist, start fresh (first run)
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("failed to load index: %w", err)
		}
	}

	return store, nil
}

// getKeyMutex returns the mutex for a given key, creating it if it doesn't exist.
// This allows per-key locking without blocking unrelated events.
func (es *EventStore) getKeyMutex(key string) *sync.Mutex {
	es.keyMutexesMu.Lock()
	defer es.keyMutexesMu.Unlock()

	if mu, exists := es.keyMutexes[key]; exists {
		return mu
	}

	// Create new mutex for this key
	mu := &sync.Mutex{}
	es.keyMutexes[key] = mu
	return mu
}

// StoreEvent persists an event and returns an idempotency response.
//
// Behavior:
//   - "created" (201): New event successfully stored
//   - "duplicate" (200): Same event received again (exact content match), idempotent
//   - "conflict" (409): Same (source, event_id) but different content, error
//
// Uses per-key locking: only events with the same (source, event_id) block each other.
// Concurrent writes to different keys proceed in parallel without contention.
func (es *EventStore) StoreEvent(event *Event) (*EventResponse, error) {
	// Compute the content hash before acquiring the lock
	event.ContentHash = event.ComputeHash()
	event.ReceivedAt = time.Now().UTC()
	event.Status = "stored"

	indexKey := indexKey(event.Source, event.EventID)

	// Acquire per-key lock (only blocks other writes to the SAME source:event_id)
	keyMutex := es.getKeyMutex(indexKey)
	keyMutex.Lock()
	defer keyMutex.Unlock()

	// Check if event already exists (read from index under per-key lock)
	es.indexMu.RLock()
	existingHash, exists := es.index[indexKey]
	es.indexMu.RUnlock()

	if exists {
		if existingHash == event.ContentHash {
			// Exact duplicate: same source, event_id, and content
			// Return 200 OK with "duplicate" status (idempotent)
			return &EventResponse{
				Status:      "duplicate",
				Source:      event.Source,
				EventID:     event.EventID,
				ContentHash: event.ContentHash,
				Message:     "Event already exists with identical content",
			}, nil
		}

		// Conflict: same (source, event_id) but different content
		// Return 409 Conflict with both hashes for debugging
		return &EventResponse{
			Status:       "conflict",
			Source:       event.Source,
			EventID:      event.EventID,
			ContentHash:  event.ContentHash,
			ExistingHash: existingHash,
			Message:      fmt.Sprintf("Conflict: event with same ID exists with different content (existing_hash=%s)", existingHash),
		}, fmt.Errorf("conflict")
	}

	// New event: write to disk
	if err := es.writeEventFile(event); err != nil {
		return nil, fmt.Errorf("failed to write event: %w", err)
	}

	// Update in-memory index (write lock)
	es.indexMu.Lock()
	es.index[indexKey] = event.ContentHash
	es.indexMu.Unlock()

	// Persist index to disk
	// Note: saveIndex() reads the full index, so we use a read lock
	if err := es.saveIndex(); err != nil {
		return nil, fmt.Errorf("failed to save index: %w", err)
	}

	return &EventResponse{
		Status:      "created",
		Source:      event.Source,
		EventID:     event.EventID,
		ContentHash: event.ContentHash,
		Message:     "Event stored successfully",
	}, nil
}

// GetEvent retrieves a stored event by source and event_id.
// Returns the full Event struct with metadata and payload.
// Returns an error if the event is not found.
func (es *EventStore) GetEvent(source, eventID string) (*Event, error) {
	// RLock for index lookup (read-only)
	es.indexMu.RLock()
	hash, exists := es.index[indexKey(source, eventID)]
	es.indexMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("event not found: source=%s event_id=%s", source, eventID)
	}

	// Read event file from disk
	filePath := filepath.Join(es.basePath, "events", source, fmt.Sprintf("%s_%s.json", eventID, hash))
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read event file: %w", err)
	}

	var event Event
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, fmt.Errorf("failed to decode event: %w", err)
	}

	return &event, nil
}

// writeEventFile atomically writes an event to disk.
// Uses the standard write-to-temp-then-rename pattern to ensure durability
// even if the process crashes during the write.
func (es *EventStore) writeEventFile(event *Event) error {
	// Ensure source directory exists
	dir := filepath.Join(es.basePath, "events", event.Source)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	// Serialize event to JSON
	data, err := json.MarshalIndent(event, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	// Determine file path (includes content hash for conflict detection)
	filePath := filepath.Join(dir, fmt.Sprintf("%s_%s.json", event.EventID, event.ContentHash))
	tmpPath := filePath + ".tmp"

	// Write to temporary file
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write temp file: %w", err)
	}

	// Atomic rename: if crash happens after this, the file is either fully written or not at all
	if err := os.Rename(tmpPath, filePath); err != nil {
		os.Remove(tmpPath) // Clean up temp file on error
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	return nil
}

// loadIndex loads the persisted index from disk.
// The index maps (source:event_id) -> content_hash for fast lookups.
func (es *EventStore) loadIndex() error {
	indexPath := filepath.Join(es.basePath, "index.json")
	data, err := os.ReadFile(indexPath)
	if err != nil {
		return err
	}

	return json.Unmarshal(data, &es.index)
}

// saveIndex persists the in-memory index to disk.
// Uses atomic write-to-temp-then-rename to ensure durability.
// Serializes concurrent index writes with indexSaveMu to prevent file system race conditions.
// Must be called holding indexMu (or after recent writes to index).
func (es *EventStore) saveIndex() error {
	// Serialize index file writes to prevent concurrent writes to same file
	es.indexSaveMu.Lock()
	defer es.indexSaveMu.Unlock()

	indexPath := filepath.Join(es.basePath, "index.json")
	tmpPath := indexPath + ".tmp"

	// Create a snapshot of the index under read lock
	es.indexMu.RLock()
	indexSnapshot := make(map[string]string)
	for k, v := range es.index {
		indexSnapshot[k] = v
	}
	es.indexMu.RUnlock()

	// Marshal the snapshot (no lock held here, safe for long I/O operation)
	data, err := json.MarshalIndent(indexSnapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal index: %w", err)
	}

	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("failed to write index temp file: %w", err)
	}

	if err := os.Rename(tmpPath, indexPath); err != nil {
		os.Remove(tmpPath) // Clean up temp file on error
		return fmt.Errorf("failed to rename index temp file: %w", err)
	}

	return nil
}

// indexKey creates a unique key for (source, event_id) combination.
// Used as the key in the in-memory index map.
func indexKey(source, eventID string) string {
	return source + ":" + eventID
}
