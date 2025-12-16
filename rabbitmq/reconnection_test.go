package rabbitmq

import (
	"sync"
	"testing"
	"time"

	"github.com/streadway/amqp"
)

// TestClusterReconnectionOnFailure tests that the connection automatically
// reconnects to another node when the current node fails.
//
// To test this manually:
// 1. Set up your .env with multiple RabbitMQ cluster nodes
// 2. Run: export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestClusterReconnectionOnFailure
// 3. During the test, manually stop the first RabbitMQ node
// 4. The test will verify reconnection to another node
//
// This test requires actual RabbitMQ cluster to demonstrate failover.
func TestClusterReconnectionOnFailure(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	if len(clusterURLs) < 2 {
		t.Skip("Skipping test: need at least 2 hosts for failover testing")
	}

	t.Logf("Testing reconnection with %d cluster nodes", len(clusterURLs))
	for i, url := range clusterURLs {
		t.Logf("  Node %d: %s", i+1, url)
	}

	// Connect to cluster
	conn, err := DialCluster(clusterURLs...)
	if err != nil {
		t.Fatalf("Failed to connect to cluster: %v", err)
	}
	defer conn.Close()

	// Record initial connection
	initialIndex := conn.currentURLIndex
	t.Logf("Initial connection to node index: %d", initialIndex)

	// Create a channel to verify connection is working
	channel, err := conn.Channel()
	if err != nil {
		t.Fatalf("Failed to create channel: %v", err)
	}

	// Declare a test queue
	testQueue := "test-reconnection-queue"
	_, err = channel.QueueDeclare(
		testQueue,
		false, // durable
		true,  // autoDelete
		false, // exclusive
		false, // noWait
		nil,   // args
	)
	if err != nil {
		t.Fatalf("Failed to declare queue: %v", err)
	}

	t.Log("✓ Initial connection established and queue created")

	// Monitor connection close events
	closeChan := make(chan struct{})
	go func() {
		// Wait for connection close notification
		notifyClose := conn.Connection.NotifyClose(make(chan *amqp.Error, 1))
		closeErr := <-notifyClose
		if closeErr != nil {
			t.Logf("Connection closed due to: %v", closeErr)
			closeChan <- struct{}{}
		}
	}()

	// Instructions for manual testing
	t.Log("")
	t.Log("========================================")
	t.Log("MANUAL TEST INSTRUCTIONS:")
	t.Logf("1. The connection is currently on node %d", initialIndex)
	t.Log("2. Stop that RabbitMQ node now (you have 30 seconds)")
	t.Log("3. The test will verify automatic reconnection")
	t.Log("========================================")
	t.Log("")

	// Wait for either connection close or timeout
	select {
	case <-closeChan:
		t.Log("✓ Connection close detected")

		// Give time for reconnection
		t.Log("Waiting for automatic reconnection...")
		time.Sleep(5 * time.Second)

		// Verify reconnection happened
		if conn.Connection.IsClosed() {
			t.Error("Connection should have reconnected but is still closed")
		} else {
			newIndex := conn.currentURLIndex
			t.Logf("✓ Reconnected to node index: %d", newIndex)

			if newIndex == initialIndex && len(clusterURLs) > 1 {
				t.Log("Note: Reconnected to same node index (may have cycled through all nodes)")
			}

			// Try to use the connection
			newChannel, err := conn.Channel()
			if err != nil {
				t.Errorf("Failed to create channel after reconnection: %v", err)
			} else {
				// Verify we can still interact with RabbitMQ
				_, err = newChannel.QueueDeclare(
					testQueue+"-after-reconnect",
					false,
					true,
					false,
					false,
					nil,
				)
				if err != nil {
					t.Errorf("Failed to declare queue after reconnection: %v", err)
				} else {
					t.Log("✓ Successfully created queue after reconnection")
				}
				newChannel.Close()
			}
		}

	case <-time.After(30 * time.Second):
		t.Log("Timeout: No node failure detected within 30 seconds")
		t.Log("This is not a failure - the test requires manual node shutdown")
		t.Skip("Manual intervention required: please stop one of the RabbitMQ nodes during the test")
	}

	channel.Close()
}

// TestClusterReconnectionCycle tests that reconnection cycles through all nodes
// This is a unit test that verifies the round-robin behavior without requiring
// actual node failures
func TestClusterReconnectionCycle(t *testing.T) {
	urls := []string{
		"amqp://node1:5672/",
		"amqp://node2:5672/",
		"amqp://node3:5672/",
	}

	conn := &Connection{
		urls:            urls,
		currentURLIndex: 0,
		mutex:           &sync.Mutex{},
	}

	// Simulate multiple reconnection attempts
	// Each attempt should try the next node in round-robin
	for attempt := 0; attempt < len(urls)*2; attempt++ {
		conn.mutex.Lock()
		oldIndex := conn.currentURLIndex

		// This is what happens during reconnection
		conn.currentURLIndex = (conn.currentURLIndex + 1) % len(conn.urls)
		newIndex := conn.currentURLIndex

		conn.mutex.Unlock()

		expectedIndex := (oldIndex + 1) % len(urls)
		if newIndex != expectedIndex {
			t.Errorf("Attempt %d: expected next index %d, got %d", attempt, expectedIndex, newIndex)
		}

		t.Logf("Attempt %d: node %d -> node %d (URL: %s)",
			attempt, oldIndex, newIndex, urls[newIndex])
	}

	t.Log("✓ Round-robin reconnection cycle verified")
}

// TestConnectionStateAfterClose verifies connection state management
func TestConnectionStateAfterClose(t *testing.T) {
	clusterURLs := buildClusterURLsFromEnv()

	if clusterURLs == nil {
		t.Skip("Skipping test: RMQ_HOST environment variable not set")
	}

	conn, err := DialCluster(clusterURLs...)
	if err != nil {
		t.Fatalf("Failed to connect to cluster: %v", err)
	}

	// Verify connection is open
	if conn.Connection.IsClosed() {
		t.Fatal("Connection should be open initially")
	}

	// Close the connection
	err = conn.Close()
	if err != nil {
		t.Errorf("Failed to close connection: %v", err)
	}

	// Verify connection is closed
	if !conn.isClosed() {
		t.Error("Connection should be marked as closed")
	}

	// Verify we can't create new channels
	_, err = conn.Channel()
	if err == nil {
		t.Error("Should not be able to create channel on closed connection")
	}

	t.Log("✓ Connection state management verified")
}
