package rabbitmq

import (
	"os"
	"testing"
)

// TestBuildClusterURLsFromEnv tests the public API function
func TestBuildClusterURLsFromEnv(t *testing.T) {
	// Save original env vars
	originalHost := os.Getenv("RMQ_HOST")
	originalPort := os.Getenv("RMQ_PORT")
	originalUser := os.Getenv("RMQ_USER")
	originalPass := os.Getenv("RMQ_PASSWORD")
	originalVHost := os.Getenv("RMQ_VHOST")

	// Restore original env vars after test
	defer func() {
		os.Setenv("RMQ_HOST", originalHost)
		os.Setenv("RMQ_PORT", originalPort)
		os.Setenv("RMQ_USER", originalUser)
		os.Setenv("RMQ_PASSWORD", originalPass)
		os.Setenv("RMQ_VHOST", originalVHost)
	}()

	t.Run("Success with all variables set", func(t *testing.T) {
		os.Setenv("RMQ_HOST", "node1,node2,node3")
		os.Setenv("RMQ_PORT", "5672")
		os.Setenv("RMQ_USER", "admin")
		os.Setenv("RMQ_PASSWORD", "secret")
		os.Setenv("RMQ_VHOST", "production")

		urls, err := BuildClusterURLsFromEnv()
		if err != nil {
			t.Fatalf("Expected no error, got: %v", err)
		}

		if len(urls) != 3 {
			t.Fatalf("Expected 3 URLs, got %d", len(urls))
		}

		expected := "amqp://admin:secret@node1:5672/production"
		if urls[0] != expected {
			t.Errorf("Expected first URL to be %s, got %s", expected, urls[0])
		}
	})

	t.Run("Success with defaults", func(t *testing.T) {
		os.Setenv("RMQ_HOST", "localhost")
		os.Unsetenv("RMQ_PORT")
		os.Unsetenv("RMQ_USER")
		os.Unsetenv("RMQ_PASSWORD")
		os.Unsetenv("RMQ_VHOST")

		urls, err := BuildClusterURLsFromEnv()
		if err != nil {
			t.Fatalf("Expected no error, got: %v", err)
		}

		if len(urls) != 1 {
			t.Fatalf("Expected 1 URL, got %d", len(urls))
		}

		expected := "amqp://guest:guest@localhost:5672/"
		if urls[0] != expected {
			t.Errorf("Expected URL to be %s, got %s", expected, urls[0])
		}
	})

	t.Run("Success with IP addresses", func(t *testing.T) {
		os.Setenv("RMQ_HOST", "192.168.1.10,192.168.1.11,192.168.1.12")
		os.Setenv("RMQ_PORT", "5673")
		os.Setenv("RMQ_USER", "user")
		os.Setenv("RMQ_PASSWORD", "pass")
		os.Setenv("RMQ_VHOST", "dev")

		urls, err := BuildClusterURLsFromEnv()
		if err != nil {
			t.Fatalf("Expected no error, got: %v", err)
		}

		if len(urls) != 3 {
			t.Fatalf("Expected 3 URLs, got %d", len(urls))
		}

		expected := "amqp://user:pass@192.168.1.10:5673/dev"
		if urls[0] != expected {
			t.Errorf("Expected first URL to be %s, got %s", expected, urls[0])
		}
	})

	t.Run("Handles whitespace in host list", func(t *testing.T) {
		os.Setenv("RMQ_HOST", " node1 , node2 , node3 ")
		os.Setenv("RMQ_PORT", "5672")

		urls, err := BuildClusterURLsFromEnv()
		if err != nil {
			t.Fatalf("Expected no error, got: %v", err)
		}

		if len(urls) != 3 {
			t.Fatalf("Expected 3 URLs, got %d", len(urls))
		}
	})

	t.Run("Error when RMQ_HOST not set", func(t *testing.T) {
		os.Unsetenv("RMQ_HOST")

		_, err := BuildClusterURLsFromEnv()
		if err == nil {
			t.Fatal("Expected error when RMQ_HOST is not set")
		}
	})

	t.Run("Error when RMQ_HOST is empty", func(t *testing.T) {
		os.Setenv("RMQ_HOST", "")

		_, err := BuildClusterURLsFromEnv()
		if err == nil {
			t.Fatal("Expected error when RMQ_HOST is empty")
		}
	})

	t.Run("Error when RMQ_HOST contains only whitespace", func(t *testing.T) {
		os.Setenv("RMQ_HOST", "  ,  ,  ")

		_, err := BuildClusterURLsFromEnv()
		if err == nil {
			t.Fatal("Expected error when RMQ_HOST contains only whitespace")
		}
	})
}

// TestBuildClusterURLsFromEnvIntegration tests with real env vars if set
func TestBuildClusterURLsFromEnvIntegration(t *testing.T) {
	// Only run if RMQ_HOST is already set (real cluster configured)
	if os.Getenv("RMQ_HOST") == "" {
		t.Skip("Skipping integration test: RMQ_HOST not set")
	}

	urls, err := BuildClusterURLsFromEnv()
	if err != nil {
		t.Fatalf("Failed to build URLs from env: %v", err)
	}

	if len(urls) == 0 {
		t.Fatal("Expected at least one URL")
	}

	t.Logf("Built %d URLs from environment", len(urls))
	for i, url := range urls {
		t.Logf("  URL %d: %s", i+1, url)
	}
}
