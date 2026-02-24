package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const baseURL = "http://localhost:8080"

// TestClient is an HTTP client for testing the webhook API.
type TestClient struct {
	baseURL string
	client  *http.Client
	logger  *log.Logger
}

// NewTestClient creates a new test client with configured timeouts.
func NewTestClient(baseURL string) *TestClient {
	return &TestClient{
		baseURL: baseURL,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
		logger: log.New(os.Stdout, "[client] ", log.LstdFlags),
	}
}

// RequestBody represents a webhook event request.
type RequestBody struct {
	Source     string                 `json:"source"`
	EventID    string                 `json:"event_id"`
	EventType  string                 `json:"event_type"`
	OccurredAt string                 `json:"occurred_at"`
	Payload    map[string]interface{} `json:"payload"`
}

// Response represents the API response.
type Response struct {
	Status       string `json:"status"`
	Source       string `json:"source"`
	EventID      string `json:"event_id"`
	ContentHash  string `json:"content_hash"`
	Message      string `json:"message"`
	ExistingHash string `json:"existing_hash"`
	Error        string `json:"error"`
}

// PostEvent sends a POST request to /v1/events.
// Returns the HTTP status code, response body, and any error.
func (tc *TestClient) PostEvent(req *RequestBody) (int, []byte, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, nil, err
	}

	httpReq, err := http.NewRequest(http.MethodPost, tc.baseURL+"/v1/events", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}

	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := tc.client.Do(httpReq)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}

	return resp.StatusCode, respBody, nil
}

// GetEvent retrieves an event by source and event_id.
// Returns the HTTP status code, response body, and any error.
func (tc *TestClient) GetEvent(source, eventID string) (int, []byte, error) {
	resp, err := tc.client.Get(fmt.Sprintf("%s/v1/events/%s/%s", tc.baseURL, source, eventID))
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}

	return resp.StatusCode, body, nil
}

// RunNormalInsert verifies that new events are stored correctly.
func RunNormalInsert(tc *TestClient) {
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("Test 1: Normal Event Insert")
	fmt.Println(repeatString("=", 63))

	req := &RequestBody{
		Source:     "partner_a",
		EventID:    "evt_001",
		EventType:  "user.created",
		OccurredAt: "2026-01-15T12:00:00Z",
		Payload: map[string]interface{}{
			"user_id": "user_123",
			"email":   "john@example.com",
		},
	}

	// Insert event
	status, body, err := tc.PostEvent(req)
	if err != nil {
		fmt.Printf("ERROR: Failed to send request: %v\n", err)
		return
	}

	fmt.Printf("\n📤 POST /v1/events\n")
	fmt.Printf("Status:  %d\n", status)
	fmt.Printf("Response:\n%s\n", prettyJSON(body))

	// Retrieve event
	status, body, err = tc.GetEvent(req.Source, req.EventID)
	if err != nil {
		fmt.Printf("ERROR: Failed to retrieve event: %v\n", err)
		return
	}

	fmt.Printf("\n📥 GET /v1/events/%s/%s\n", req.Source, req.EventID)
	fmt.Printf("Status:  %d\n", status)
	fmt.Printf("Response:\n%s\n", prettyJSON(body))

	if status == http.StatusOK {
		fmt.Println("\n✅ PASS: Event inserted and retrieved successfully")
	} else {
		fmt.Println("\n❌ FAIL: Expected 200 OK, got", status)
	}
}

// RunDuplicateHandling verifies idempotent behavior for identical retries.
func RunDuplicateHandling(tc *TestClient) {
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("Test 2: Duplicate Event Handling (Idempotency)")
	fmt.Println(repeatString("=", 63))

	req := &RequestBody{
		Source:     "partner_b",
		EventID:    "evt_002",
		EventType:  "order.placed",
		OccurredAt: "2026-01-15T13:00:00Z",
		Payload: map[string]interface{}{
			"order_id": "ord_456",
			"amount":   99.99,
		},
	}

	// First POST
	status1, body1, _ := tc.PostEvent(req)
	fmt.Printf("\n📤 First POST /v1/events\n")
	fmt.Printf("Status:  %d\n", status1)
	fmt.Printf("Response:\n%s\n", prettyJSON(body1))

	var resp1 Response
	json.Unmarshal(body1, &resp1)
	hash1 := resp1.ContentHash

	// Wait a bit to show they're different requests
	time.Sleep(100 * time.Millisecond)

	// Retry with identical content (should return 200 OK with "duplicate" status)
	status2, body2, _ := tc.PostEvent(req)
	fmt.Printf("\n📤 Retry POST /v1/events (identical content)\n")
	fmt.Printf("Status:  %d\n", status2)
	fmt.Printf("Response:\n%s\n", prettyJSON(body2))

	var resp2 Response
	json.Unmarshal(body2, &resp2)

	fmt.Printf("\nContent Hash Comparison:\n")
	fmt.Printf("  First insert:  %s\n", hash1)
	fmt.Printf("  Duplicate:     %s\n", resp2.ContentHash)
	fmt.Printf("  Match:         %v\n", hash1 == resp2.ContentHash)

	if status2 == http.StatusOK && resp2.Status == "duplicate" {
		fmt.Println("\n✅ PASS: Duplicate correctly identified and handled idempotently")
	} else {
		fmt.Printf("\n❌ FAIL: Expected 200 OK with 'duplicate' status, got %d/%s\n", status2, resp2.Status)
	}
}

// RunConflictDetection verifies conflict handling for same ID, different content.
func RunConflictDetection(tc *TestClient) {
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("Test 3: Conflict Detection (Same ID, Different Content)")
	fmt.Println(repeatString("=", 63))

	req1 := &RequestBody{
		Source:     "partner_c",
		EventID:    "evt_003",
		EventType:  "payment.completed",
		OccurredAt: "2026-01-15T14:00:00Z",
		Payload: map[string]interface{}{
			"transaction_id": "txn_789",
			"status":         "completed",
		},
	}

	// First POST
	status1, body1, _ := tc.PostEvent(req1)
	fmt.Printf("\n📤 First POST /v1/events\n")
	fmt.Printf("Status:  %d\n", status1)
	fmt.Printf("Response:\n%s\n", prettyJSON(body1))

	var resp1 Response
	json.Unmarshal(body1, &resp1)
	hash1 := resp1.ContentHash

	// Second POST with same source/event_id but different content
	req2 := &RequestBody{
		Source:     "partner_c",
		EventID:    "evt_003", // Same ID
		EventType:  "payment.completed",
		OccurredAt: "2026-01-15T14:00:00Z",
		Payload: map[string]interface{}{
			"transaction_id": "txn_789",
			"status":         "failed", // Different content!
		},
	}

	status2, body2, _ := tc.PostEvent(req2)
	fmt.Printf("\n📤 Conflicting POST /v1/events\n")
	fmt.Printf("Status:  %d\n", status2)
	fmt.Printf("Response:\n%s\n", prettyJSON(body2))

	var resp2 Response
	json.Unmarshal(body2, &resp2)

	fmt.Printf("\nConflict Analysis:\n")
	fmt.Printf("  Event ID:           %s (same)\n", req1.EventID)
	fmt.Printf("  Original hash:      %s\n", hash1)
	fmt.Printf("  Conflicting hash:   %s\n", resp2.ContentHash)
	fmt.Printf("  Existing hash:      %s\n", resp2.ExistingHash)
	fmt.Printf("  Hashes match:       %v\n", hash1 == resp2.ExistingHash)

	if status2 == http.StatusConflict && resp2.Status == "conflict" {
		fmt.Println("\n✅ PASS: Conflict correctly detected and reported")
	} else {
		fmt.Printf("\n❌ FAIL: Expected 409 Conflict, got %d/%s\n", status2, resp2.Status)
	}
}

// RunBurstMode simulates webhook retry storms with concurrent requests.
// All requests target the same (source, event_id) to test idempotency under load.
func RunBurstMode(tc *TestClient) {
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("Test 4: Burst Mode (Concurrent Requests - Retry Storm)")
	fmt.Println(repeatString("=", 63))

	const numRequests = 100
	const numWorkers = 10

	var successCount, duplicateCount, conflictCount, errorCount int32

	fmt.Printf("\nConfiguration:\n")
	fmt.Printf("  Total Requests:  %d\n", numRequests)
	fmt.Printf("  Concurrent Workers: %d\n", numWorkers)
	fmt.Printf("  Target Event:    source='partner_burst' event_id='evt_burst_001'\n")

	start := time.Now()

	// Work distribution channel
	jobs := make(chan int, numRequests)

	// Distribute work
	go func() {
		for i := 0; i < numRequests; i++ {
			jobs <- i
		}
		close(jobs)
	}()

	// Start worker goroutines
	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			for requestNum := range jobs {
				// All requests target the same event to test idempotency
				req := &RequestBody{
					Source:     "partner_burst",
					EventID:    "evt_burst_001",
					EventType:  "bulk.test",
					OccurredAt: "2026-01-15T15:00:00Z",
					Payload: map[string]interface{}{
						"request_index": requestNum,
						"worker_id":     workerID,
						"timestamp_ms":  time.Now().UnixMilli(),
					},
				}

				status, _, _ := tc.PostEvent(req)
				switch status {
				case http.StatusCreated:
					atomic.AddInt32(&successCount, 1)
				case http.StatusOK:
					atomic.AddInt32(&duplicateCount, 1)
				case http.StatusConflict:
					atomic.AddInt32(&conflictCount, 1)
				default:
					atomic.AddInt32(&errorCount, 1)
				}
			}
		}(w)
	}

	// Wait for all workers to complete
	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("\nResults:\n")
	fmt.Printf("  Duration:        %v\n", elapsed)
	fmt.Printf("  Throughput:      %.0f req/sec\n", float64(numRequests)/elapsed.Seconds())
	fmt.Printf("  Created:         %d (201)\n", successCount)
	fmt.Printf("  Duplicate:       %d (200)\n", duplicateCount)
	fmt.Printf("  Conflict:        %d (409)\n", conflictCount)
	fmt.Printf("  Error:           %d\n", errorCount)

	// Verify correctness
	if successCount == 1 && duplicateCount == int32(numRequests-1) && conflictCount == 0 {
		fmt.Println("\n✅ PASS: All requests handled correctly under concurrency")
		fmt.Println("   ✓ Exactly 1 event created on first request")
		fmt.Println("   ✓ All subsequent requests treated as duplicates (idempotent)")
		fmt.Println("   ✓ No conflicts despite concurrent writes")
	} else {
		fmt.Printf("\n❌ FAIL: Unexpected results\n")
		fmt.Printf("   Expected: 1 created, %d duplicates, 0 conflicts\n", numRequests-1)
		fmt.Printf("   Got:      %d created, %d duplicates, %d conflicts\n", successCount, duplicateCount, conflictCount)
	}
}

// RunValidationErrors tests validation of required fields.
func RunValidationErrors(tc *TestClient) {
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("Test 5: Validation Error Handling")
	fmt.Println(repeatString("=", 63))

	testCases := []struct {
		name     string
		req      *RequestBody
		expected int
	}{
		{
			name: "Missing source",
			req: &RequestBody{
				EventID:    "evt_valid",
				EventType:  "test",
				OccurredAt: "2026-01-15T12:00:00Z",
				Payload:    map[string]interface{}{},
			},
			expected: http.StatusBadRequest,
		},
		{
			name: "Invalid timestamp format",
			req: &RequestBody{
				Source:     "test",
				EventID:    "evt_valid",
				EventType:  "test",
				OccurredAt: "not-a-timestamp",
				Payload:    map[string]interface{}{},
			},
			expected: http.StatusBadRequest,
		},
		{
			name: "Missing payload",
			req: &RequestBody{
				Source:     "test",
				EventID:    "evt_valid",
				EventType:  "test",
				OccurredAt: "2026-01-15T12:00:00Z",
			},
			expected: http.StatusBadRequest,
		},
	}

	for _, testCase := range testCases {
		status, _, _ := tc.PostEvent(testCase.req)
		result := "✓"
		if status != testCase.expected {
			result = "✗"
		}
		fmt.Printf("%s %s: Got %d (expected %d)\n", result, testCase.name, status, testCase.expected)
	}
}

// prettyJSON formats JSON for readable output.
func prettyJSON(data []byte) string {
	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		return string(data)
	}
	pretty, _ := json.MarshalIndent(obj, "", "  ")
	return string(pretty)
}

// repeatString returns a string repeated n times.
func repeatString(s string, n int) string {
	result := ""
	for i := 0; i < n; i++ {
		result += s
	}
	return result
}

// RunAllTests executes all test scenarios.
func RunAllTests() {
	fmt.Println("")
	fmt.Println(repeatString("=", 63))
	fmt.Println("             WEBHOOK API CLIENT TEST SUITE")
	fmt.Println(repeatString("=", 63))

	tc := NewTestClient(baseURL)

	// Wait for server to be ready
	fmt.Println("\n⏳ Waiting for server at " + baseURL + "...")
	for i := 0; i < 30; i++ {
		resp, err := tc.client.Get(baseURL + "/health")
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			fmt.Println("✅ Server is ready!")
			break
		}
		if err == nil {
			resp.Body.Close()
		}
		if i == 29 {
			fmt.Println("❌ Server did not become ready in time. Is it running?")
			return
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Run all test scenarios
	RunNormalInsert(tc)
	RunDuplicateHandling(tc)
	RunConflictDetection(tc)
	RunBurstMode(tc)
	RunValidationErrors(tc)

	// Summary
	fmt.Println("\n" + repeatString("=", 63))
	fmt.Println("                   ALL TESTS COMPLETED")
	fmt.Println(repeatString("=", 63))
	fmt.Println()
}

func runIntegrationTests() {
	RunAllTests()
}

// To run integration tests: go run main.go handlers.go models.go storage.go client_integration_test.go &
// In another terminal: go run client_integration_test.go -run-only
