package rabbitmq

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestChannelOptionsBackwardCompatibility tests single ConnectionString (legacy)
func TestChannelOptionsBackwardCompatibility(t *testing.T) {
	options := &ChannelOptions{
		ConnectionString: "amqp://guest:guest@localhost:5672/",
		QueueName:        "test-queue",
	}

	if options.ConnectionString == "" {
		t.Error("ConnectionString should not be empty")
	}

	if len(options.ConnectionStrings) != 0 {
		t.Error("ConnectionStrings should be empty when not set")
	}
}

// TestChannelOptionsClusterSupport tests new ConnectionStrings field
func TestChannelOptionsClusterSupport(t *testing.T) {
	options := &ChannelOptions{
		ConnectionStrings: []string{
			"amqp://guest:guest@node1:5672/",
			"amqp://guest:guest@node2:5672/",
			"amqp://guest:guest@node3:5672/",
		},
		QueueName: "test-queue",
	}

	if len(options.ConnectionStrings) != 3 {
		t.Errorf("Expected 3 connection strings, got %d", len(options.ConnectionStrings))
	}
}

// TestChannelOptionsBothFields tests behavior when both fields are set
func TestChannelOptionsBothFields(t *testing.T) {
	options := &ChannelOptions{
		ConnectionString: "amqp://guest:guest@localhost:5672/",
		ConnectionStrings: []string{
			"amqp://guest:guest@node1:5672/",
			"amqp://guest:guest@node2:5672/",
		},
		QueueName: "test-queue",
	}

	// ConnectionStrings should take precedence
	if len(options.ConnectionStrings) != 2 {
		t.Errorf("Expected 2 connection strings, got %d", len(options.ConnectionStrings))
	}

	// Note: The actual precedence is tested in NewRmqClient integration tests
}

// TestNewRmqClientSingleConnection tests creating client with single connection
func TestNewRmqClientSingleConnection(t *testing.T) {
	t.Skip("Skipping test that requires actual RabbitMQ server")

	options := &ChannelOptions{
		ConnectionString: "amqp://guest:guest@localhost:5672/",
		QueueName:        "test-queue",
	}

	client := NewRmqClient(options)
	if client == nil {
		t.Fatal("Client should not be nil")
	}
	defer client.Close()

	if client.Conn == nil {
		t.Error("Connection should not be nil")
	}

	if client.Channel == nil {
		t.Error("Channel should not be nil")
	}

	if client.Options != options {
		t.Error("Options should match provided options")
	}
}

// TestNewRmqClientClusterConnection tests creating client with cluster
func TestNewRmqClientClusterConnection(t *testing.T) {
	t.Skip("Skipping test that requires actual RabbitMQ cluster")

	options := &ChannelOptions{
		ConnectionStrings: []string{
			"amqp://guest:guest@node1:5672/",
			"amqp://guest:guest@node2:5672/",
			"amqp://guest:guest@node3:5672/",
		},
		QueueName: "test-queue",
	}

	client := NewRmqClient(options)
	if client == nil {
		t.Fatal("Client should not be nil")
	}
	defer client.Close()

	if client.Conn == nil {
		t.Error("Connection should not be nil")
	}

	if len(client.Conn.urls) != 3 {
		t.Errorf("Expected 3 URLs in connection, got %d", len(client.Conn.urls))
	}
}

// TestNewRmqClientPrecedence tests that ConnectionStrings takes precedence
func TestNewRmqClientPrecedence(t *testing.T) {
	t.Skip("Skipping test that requires actual RabbitMQ cluster")

	options := &ChannelOptions{
		ConnectionString: "amqp://guest:guest@localhost:5672/",
		ConnectionStrings: []string{
			"amqp://guest:guest@node1:5672/",
			"amqp://guest:guest@node2:5672/",
		},
		QueueName: "test-queue",
	}

	client := NewRmqClient(options)
	if client == nil {
		t.Fatal("Client should not be nil")
	}
	defer client.Close()

	// Should use ConnectionStrings, not ConnectionString
	if len(client.Conn.urls) != 2 {
		t.Errorf("Expected ConnectionStrings to be used (2 URLs), got %d", len(client.Conn.urls))
	}
}

// TestChannelOptionsValidation tests various option combinations
func TestChannelOptionsValidation(t *testing.T) {
	tests := []struct {
		name    string
		options *ChannelOptions
		valid   bool
	}{
		{
			name: "Valid single connection",
			options: &ChannelOptions{
				ConnectionString: "amqp://localhost:5672/",
				QueueName:        "test",
			},
			valid: true,
		},
		{
			name: "Valid cluster connection",
			options: &ChannelOptions{
				ConnectionStrings: []string{"amqp://localhost:5672/"},
				QueueName:         "test",
			},
			valid: true,
		},
		{
			name: "No connection string",
			options: &ChannelOptions{
				QueueName: "test",
			},
			valid: false,
		},
		{
			name: "Empty ConnectionStrings slice",
			options: &ChannelOptions{
				ConnectionStrings: []string{},
				QueueName:         "test",
			},
			valid: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hasConnection := tt.options.ConnectionString != "" || len(tt.options.ConnectionStrings) > 0
			if hasConnection != tt.valid {
				t.Errorf("Expected valid=%v, got hasConnection=%v", tt.valid, hasConnection)
			}
		})
	}
}

// TestQueueExchangeTypes tests that QueueExchangeType constants are defined
func TestQueueExchangeTypes(t *testing.T) {
	if Direct != "direct" {
		t.Errorf("Direct exchange type should be 'direct', got %s", Direct)
	}

	if Fanout != "fanout" {
		t.Errorf("Fanout exchange type should be 'fanout', got %s", Fanout)
	}

	if Delayed != "x-delayed-message" {
		t.Errorf("Delayed exchange type should be 'x-delayed-message', got %s", Delayed)
	}

	if Deduplication != "x-message-deduplication" {
		t.Errorf("Deduplication exchange type should be 'x-message-deduplication', got %s", Deduplication)
	}
}

// TestRmqClientStructure tests the RmqClient struct
func TestRmqClientStructure(t *testing.T) {
	options := &ChannelOptions{
		ConnectionString: "amqp://localhost:5672/",
		QueueName:        "test",
	}

	client := &RmqClient{
		Options: options,
		Channel: nil,
		Conn:    nil,
	}

	if client.Options == nil {
		t.Error("Options should not be nil")
	}

	if client.Options.QueueName != "test" {
		t.Errorf("Expected QueueName to be 'test', got %s", client.Options.QueueName)
	}
}

// TestClusterConnectionFromEnv tests cluster connection using environment variables
// This test requires actual RabbitMQ cluster to be configured via environment variables:
// - RMQ_HOST: comma-separated IPs/hostnames (e.g., "192.168.1.10,192.168.1.11")
// - RMQ_PORT: port number (optional)
// - RMQ_USER: username (optional)
// - RMQ_PASS: password (optional)
//
// To run this test:
// 1. Create a .env file with your RabbitMQ cluster configuration
// 2. Load the environment: source .env (or use godotenv)
// 3. Run: go test -v -run TestClusterConnectionFromEnv
func TestClusterConnectionFromEnv(t *testing.T) {
	// Read RabbitMQ configuration from environment variables
	rmqHost := os.Getenv("RMQ_HOST")

	if rmqHost == "" {
		t.Skip("Skipping cluster test: RMQ_HOST environment variable not set")
	}

	rmqPort := os.Getenv("RMQ_PORT")
	rmqUser := os.Getenv("RMQ_USER")
	rmqPass := os.Getenv("RMQ_PASSWORD")
	rmqVHost := os.Getenv("RMQ_VHOST")

	var clusterURLs []string

	// Split the comma-separated hosts
	hosts := strings.Split(rmqHost, ",")

	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}

		// Build AMQP URL: amqp://user:pass@host:port/
		url := fmt.Sprintf("amqp://%s:%s@%s:%s/%s", rmqUser, rmqPass, host, rmqPort, rmqVHost)
		clusterURLs = append(clusterURLs, url)
	}

	if len(clusterURLs) == 0 {
		t.Fatal("No cluster URLs built from RMQ_HOST")
	}

	t.Logf("Testing cluster connection with %d nodes", len(clusterURLs))
	for i, url := range clusterURLs {
		t.Logf("  Node %d: %s", i+1, url)
	}

	// Test creating RmqClient with cluster configuration
	options := &ChannelOptions{
		ConnectionStrings: clusterURLs,
		QueueName:         "test-cluster-queue",
		QueueDurable:      true,
	}

	client := NewRmqClient(options)
	if client == nil {
		t.Fatal("Failed to create RmqClient")
	}
	defer client.Close()

	// Verify connection
	if client.Conn == nil {
		t.Error("Connection should not be nil")
	}

	if client.Channel == nil {
		t.Error("Channel should not be nil")
	}

	// Verify cluster URLs were stored
	if len(client.Conn.urls) != len(clusterURLs) {
		t.Errorf("Expected %d URLs in connection, got %d", len(clusterURLs), len(client.Conn.urls))
	}

	// Test opening channel
	err := client.OpenChannel(options)
	if err != nil {
		t.Errorf("Failed to open channel: %v", err)
	}

	t.Log("Successfully connected to RabbitMQ cluster")
	t.Logf("Current connection URL index: %d", client.Conn.currentURLIndex)
}
