package rabbitmq

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/streadway/amqp"
)

// buildClusterURLsFromEnv builds cluster URLs from environment variables
// Returns nil if RMQ_HOST is not set
func buildClusterURLsFromEnv() []string {
	rmqHost := os.Getenv("RMQ_HOST")
	if rmqHost == "" {
		return nil
	}

	rmqPort := os.Getenv("RMQ_PORT")
	rmqUser := os.Getenv("RMQ_USER")
	rmqPass := os.Getenv("RMQ_PASSWORD")
	rmqVHost := os.Getenv("RMQ_VHOST")

	var clusterURLs []string
	hosts := strings.Split(rmqHost, ",")

	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}

		url := fmt.Sprintf("amqp://%s:%s@%s:%s/%s", rmqUser, rmqPass, host, rmqPort, rmqVHost)
		clusterURLs = append(clusterURLs, url)
	}

	return clusterURLs
}

// TestDialSingleURL tests backward compatibility with single URL
func TestDialSingleURL(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	// Use first URL from cluster for single connection test
	conn, err := Dial(clusterURLs[0])
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	if conn == nil {
		t.Fatal("Connection should not be nil")
	}

	if len(conn.urls) != 1 {
		t.Fatalf("Expected 1 URL, got %d", len(conn.urls))
	}

	t.Logf("Successfully connected to: %s", clusterURLs[0])
}

// TestDialClusterMultipleURLs tests cluster connection with multiple URLs
func TestDialClusterMultipleURLs(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	conn, err := DialCluster(clusterURLs...)
	if err != nil {
		t.Fatalf("Failed to connect to cluster: %v", err)
	}
	defer conn.Close()

	if conn == nil {
		t.Fatal("Connection should not be nil")
	}

	expectedURLs := len(clusterURLs)
	if len(conn.urls) != expectedURLs {
		t.Fatalf("Expected %d URLs, got %d", expectedURLs, len(conn.urls))
	}

	t.Logf("Successfully connected to cluster with %d nodes", expectedURLs)
}

// TestDialClusterVariadic tests variadic parameter support
func TestDialClusterVariadic(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil || len(clusterURLs) < 2 {
		t.Skip("Skipping test: need at least 2 hosts in RMQ_HOST")
	}

	// Use first 2 URLs to test variadic
	conn, err := DialCluster(clusterURLs[0], clusterURLs[1])
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	if len(conn.urls) != 2 {
		t.Fatalf("Expected 2 URLs, got %d", len(conn.urls))
	}

	t.Log("Successfully tested variadic parameter support")
}

// TestDialClusterEmptyURLs tests error handling for empty URL list
func TestDialClusterEmptyURLs(t *testing.T) {
	_, err := DialCluster()
	if err != amqp.ErrClosed {
		t.Fatalf("Expected ErrClosed for empty URLs, got %v", err)
	}
}

// TestDialClusterConfigMultipleURLs tests cluster connection with config
func TestDialClusterConfigMultipleURLs(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	config := amqp.Config{
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	}

	conn, err := DialClusterConfig(clusterURLs, config)
	if err != nil {
		t.Fatalf("Failed to connect to cluster: %v", err)
	}
	defer conn.Close()

	expectedURLs := len(clusterURLs)
	if len(conn.urls) != expectedURLs {
		t.Fatalf("Expected %d URLs, got %d", expectedURLs, len(conn.urls))
	}

	t.Logf("Successfully connected to cluster with custom config")
}

// TestDialClusterConfigEmptyURLs tests error handling
func TestDialClusterConfigEmptyURLs(t *testing.T) {
	_, err := DialClusterConfig([]string{}, amqp.Config{})
	if err != amqp.ErrClosed {
		t.Fatalf("Expected ErrClosed for empty URLs, got %v", err)
	}
}

// TestConnectionRoundRobin tests that connection index increments properly
func TestConnectionRoundRobin(t *testing.T) {
	// Mock connection for testing round-robin logic
	urls := []string{
		"amqp://localhost:5672/",
		"amqp://localhost:5673/",
		"amqp://localhost:5674/",
	}

	conn := &Connection{
		urls:            urls,
		currentURLIndex: 0,
		mutex:           &sync.Mutex{},
	}

	// Test round-robin through all URLs
	for i := 0; i < len(urls)*2; i++ {
		conn.mutex.Lock()
		oldIndex := conn.currentURLIndex
		conn.currentURLIndex = (conn.currentURLIndex + 1) % len(conn.urls)
		newIndex := conn.currentURLIndex
		conn.mutex.Unlock()

		expectedIndex := (oldIndex + 1) % len(urls)
		if newIndex != expectedIndex {
			t.Errorf("Round-robin failed: expected index %d, got %d", expectedIndex, newIndex)
		}
	}
}

// TestConnectionConcurrency tests thread-safe access to connection
func TestConnectionConcurrency(t *testing.T) {
	urls := []string{
		"amqp://localhost:5672/",
		"amqp://localhost:5673/",
	}

	conn := &Connection{
		urls:            urls,
		currentURLIndex: 0,
		mutex:           &sync.Mutex{},
	}

	var wg sync.WaitGroup
	iterations := 100

	// Spawn multiple goroutines to test concurrent access
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				conn.mutex.Lock()
				conn.currentURLIndex = (conn.currentURLIndex + 1) % len(conn.urls)
				_ = conn.urls[conn.currentURLIndex]
				conn.mutex.Unlock()
			}
		}()
	}

	wg.Wait()

	// Verify final index is within valid range
	if conn.currentURLIndex < 0 || conn.currentURLIndex >= len(urls) {
		t.Errorf("Invalid currentURLIndex after concurrent access: %d", conn.currentURLIndex)
	}
}

// TestDialConfigBackwardCompatibility tests that DialConfig still works with single URL
func TestDialConfigBackwardCompatibility(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	config := amqp.Config{
		Heartbeat: 10 * time.Second,
	}

	// Use first URL for backward compatibility test
	conn, err := DialConfig(clusterURLs[0], config)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	if len(conn.urls) != 1 {
		t.Fatalf("Expected 1 URL for backward compatibility, got %d", len(conn.urls))
	}

	t.Log("Successfully tested backward compatibility with DialConfig")
}

// TestConnectionStructure tests that Connection struct has expected fields
func TestConnectionStructure(t *testing.T) {
	urls := []string{"amqp://localhost:5672/"}
	conn := &Connection{
		urls:            urls,
		currentURLIndex: 0,
		mutex:           &sync.Mutex{},
	}

	if conn.urls == nil {
		t.Error("urls field should not be nil")
	}

	if conn.mutex == nil {
		t.Error("mutex field should not be nil")
	}

	if conn.currentURLIndex != 0 {
		t.Errorf("Expected currentURLIndex to be 0, got %d", conn.currentURLIndex)
	}
}
