package main

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

// TestConcurrentDuplicateDetection verifies that concurrent identical requests
// are properly serialized and only the first one writes the file.
func TestConcurrentDuplicateDetection(t *testing.T) {
	store, err := NewEventStore("/tmp/test_event_store_concurrent")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer cleanupStore("/tmp/test_event_store_concurrent")

	event := &Event{
		Source:     "test_source",
		EventID:    "evt_concurrent_123",
		EventType:  "test.event",
		OccurredAt: "2026-01-15T12:34:56Z",
		Payload:    map[string]interface{}{"key": "value"},
	}

	var wg sync.WaitGroup
	numRequests := 10
	duplicateCount := int32(0)
	createdCount := int32(0)
	errorCount := int32(0)

	// Launch 10 concurrent requests with identical event
	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			// Each goroutine sends the same event
			response, err := store.StoreEvent(event)
			if err != nil {
				atomic.AddInt32(&errorCount, 1)
				return
			}

			if response.Status == "duplicate" {
				atomic.AddInt32(&duplicateCount, 1)
			} else if response.Status == "created" {
				atomic.AddInt32(&createdCount, 1)
			}
		}()
	}

	wg.Wait()

	// Verify: exactly 1 should be "created", rest should be "duplicate"
	t.Logf("Results: created=%d, duplicate=%d, errors=%d", createdCount, duplicateCount, errorCount)

	if createdCount != 1 {
		t.Errorf("expected exactly 1 'created', got %d", createdCount)
	}
	if duplicateCount != int32(numRequests-1) {
		t.Errorf("expected %d 'duplicate', got %d", numRequests-1, duplicateCount)
	}
	if errorCount != 0 {
		t.Errorf("expected 0 errors, got %d", errorCount)
	}
}

func cleanupStore(path string) {
	_ = os.RemoveAll(path)
}

// TestConcurrentDifferentEventsFixed is a corrected version handling rune conversion
func TestConcurrentDifferentEventsFixed(t *testing.T) {
	store, err := NewEventStore("/tmp/test_event_store_parallel_fixed")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer cleanupStore("/tmp/test_event_store_parallel_fixed")

	numEvents := 50
	var wg sync.WaitGroup
	successCount := int32(0)

	// Launch concurrent writes to different events
	for i := 0; i < numEvents; i++ {
		wg.Add(1)
		go func(eventNum int) {
			defer wg.Done()

			event := &Event{
				Source:     "test_source",
				EventID:    fmt.Sprintf("evt_%d", eventNum),
				EventType:  "test.event",
				OccurredAt: "2026-01-15T12:34:56Z",
				Payload:    map[string]interface{}{"num": eventNum},
			}

			response, err := store.StoreEvent(event)
			if err != nil {
				t.Errorf("failed to store event %d: %v", eventNum, err)
				return
			}

			if response.Status == "created" {
				atomic.AddInt32(&successCount, 1)
			}
		}(i)
	}

	wg.Wait()

	if successCount != int32(numEvents) {
		t.Errorf("expected all %d events to be created, got %d", numEvents, successCount)
	}
}

// TestConcurrentConflictDetection verifies that concurrent requests with the same
// (source, event_id) but different content result in exactly 1 "created" and rest "conflict"
func TestConcurrentConflictDetection(t *testing.T) {
	store, err := NewEventStore("/tmp/test_event_store_conflict")
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer cleanupStore("/tmp/test_event_store_conflict")

	const numRequests = 10
	var wg sync.WaitGroup
	createdCount := int32(0)
	conflictCount := int32(0)
	errorCount := int32(0)

	// Launch requests with same (source, event_id) but DIFFERENT payloads
	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func(requestNum int) {
			defer wg.Done()

			// Same source and event_id, but different payload each time
			event := &Event{
				Source:     "conflict_source",
				EventID:    "evt_conflict_001", // Same ID for all
				EventType:  "test.conflict",
				OccurredAt: "2026-01-15T12:34:56Z",
				Payload: map[string]interface{}{
					"request_number": requestNum,
					"status":         "pending",
					"data":           fmt.Sprintf("value_%d", requestNum),
				},
			}

			response, err := store.StoreEvent(event)
			if err != nil {
				// err indicates a conflict
				if response != nil && response.Status == "conflict" {
					atomic.AddInt32(&conflictCount, 1)
				} else {
					atomic.AddInt32(&errorCount, 1)
				}
				return
			}

			if response.Status == "created" {
				atomic.AddInt32(&createdCount, 1)
			} else if response.Status == "conflict" {
				atomic.AddInt32(&conflictCount, 1)
			}
		}(i)
	}

	wg.Wait()

	t.Logf("Results: created=%d, conflict=%d, errors=%d", createdCount, conflictCount, errorCount)

	// Verify: exactly 1 should succeed with "created", rest should be "conflict"
	if createdCount != 1 {
		t.Errorf("expected exactly 1 'created', got %d", createdCount)
	}
	if conflictCount != int32(numRequests-1) {
		t.Errorf("expected %d 'conflict', got %d", numRequests-1, conflictCount)
	}
	if errorCount != 0 {
		t.Errorf("expected 0 unexpected errors, got %d", errorCount)
	}
}
