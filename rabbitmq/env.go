package rabbitmq

import (
	"fmt"
	"os"
	"strings"
)

// BuildClusterURLsFromEnv builds RabbitMQ cluster connection URLs from environment variables.
// This is a convenience function for configuring cluster connections from environment.
//
// Environment Variables:
//   - RMQ_HOST (required): Comma-separated list of IPs/hostnames (e.g., "node1,node2,node3")
//   - RMQ_PORT (optional): Port number (default: "5672")
//   - RMQ_USER (optional): Username (default: "guest")
//   - RMQ_PASSWORD (optional): Password (default: "guest")
//   - RMQ_VHOST (optional): Virtual host (default: "")
//
// Returns:
//   - []string: Array of AMQP connection URLs
//   - error: Error if RMQ_HOST is not set or empty
//
// Example:
//
//	// Set environment variables
//	os.Setenv("RMQ_HOST", "192.168.1.10,192.168.1.11,192.168.1.12")
//	os.Setenv("RMQ_PORT", "5672")
//	os.Setenv("RMQ_USER", "admin")
//	os.Setenv("RMQ_PASSWORD", "secret")
//
//	// Build cluster URLs
//	urls, err := rabbitmq.BuildClusterURLsFromEnv()
//	if err != nil {
//	    log.Fatal(err)
//	}
//
//	// Connect to cluster
//	conn, err := rabbitmq.DialCluster(urls...)
func BuildClusterURLsFromEnv() ([]string, error) {
	rmqHost := os.Getenv("RMQ_HOST")
	if rmqHost == "" {
		return nil, fmt.Errorf("RMQ_HOST environment variable is not set")
	}

	rmqPort := os.Getenv("RMQ_PORT")
	if rmqPort == "" {
		rmqPort = "5672"
	}

	rmqUser := os.Getenv("RMQ_USER")
	if rmqUser == "" {
		rmqUser = "guest"
	}

	rmqPass := os.Getenv("RMQ_PASSWORD")
	if rmqPass == "" {
		rmqPass = "guest"
	}

	rmqVHost := os.Getenv("RMQ_VHOST")

	var clusterURLs []string
	hosts := strings.Split(rmqHost, ",")

	for _, host := range hosts {
		host = strings.TrimSpace(host)
		if host == "" {
			continue
		}

		// Build AMQP URL: amqp://user:pass@host:port/vhost
		url := fmt.Sprintf("amqp://%s:%s@%s:%s/%s", rmqUser, rmqPass, host, rmqPort, rmqVHost)
		clusterURLs = append(clusterURLs, url)
	}

	if len(clusterURLs) == 0 {
		return nil, fmt.Errorf("no valid hosts found in RMQ_HOST")
	}

	return clusterURLs, nil
}
