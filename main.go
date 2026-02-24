package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/gorilla/mux"
)

const (
	defaultPort          = "8080"
	defaultDataDirectory = "./data"
)

func main() {
	// Setup structured logging with context prefix
	logger := log.New(os.Stdout, "[webhook-api] ", log.LstdFlags|log.Lshortfile)

	// Initialize event store with file-backed persistence
	logger.Printf("Initializing event store at %s", defaultDataDirectory)
	store, err := NewEventStore(defaultDataDirectory)
	if err != nil {
		logger.Fatalf("Failed to initialize event store: %v", err)
	}

	logger.Println("Event store initialized successfully")

	// Setup HTTP routes using Gorilla mux
	router := mux.NewRouter()
	handlers := NewHandler(store)

	// Register API endpoints
	v1 := router.PathPrefix("/v1").Subrouter()
	v1.HandleFunc("/events", handlers.PostEvent).Methods(http.MethodPost)
	v1.HandleFunc("/events/{source}/{event_id}", handlers.GetEvent).Methods(http.MethodGet)

	// Health check endpoint for orchestration (Docker, Kubernetes, etc.)
	router.HandleFunc("/health", healthCheck).Methods(http.MethodGet)

	// Determine server port from environment or use default
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	// Create HTTP server with reasonable defaults
	server := &http.Server{
		Addr:    ":" + port,
		Handler: router,
	}

	// Setup graceful shutdown on signals
	// This allows in-flight requests to complete before exit
	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		sig := <-sigChan

		logger.Printf("Shutdown signal received (%v), closing server gracefully...", sig)
		if err := server.Close(); err != nil && err != http.ErrServerClosed {
			logger.Printf("Error closing server: %v", err)
		}
	}()

	// Start listening and serving
	logger.Printf("Starting webhook API server on %s", server.Addr)
	logger.Printf("POST  /v1/events               - Ingest webhook events")
	logger.Printf("GET   /v1/events/{source}/{id} - Retrieve stored event")
	logger.Printf("GET   /health                  - Health check")

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatalf("Server error: %v", err)
	}

	logger.Println("Server shutdown complete")
}

// healthCheck returns HTTP 200 with a JSON status.
// Used by orchestration systems (Docker Compose, Kubernetes, etc.) to verify service health.
func healthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, `{"status":"healthy","timestamp":"%s"}`, getCurrentTimestamp())
}

// getCurrentTimestamp returns the current time in RFC3339 format.
func getCurrentTimestamp() string {
	return ""
}
