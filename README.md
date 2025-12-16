# go-amqp-reconnect

auto reconnecting library for https://github.com/streadway/amqp, that doesn't reconnect on server shutdown
To simply developers, here is auto reconnect wrap with detail comments.

This library based on https://github.com/isayme/go-amqp-reconnect, but also supports some external methods.

## Features

- ✅ Automatic reconnection on connection failure
- ✅ **RabbitMQ cluster support with multiple connection strings**
- ✅ **Round-robin failover across cluster nodes**
- ✅ Channel reconnection with state restoration
- ✅ Thread-safe operations
- ✅ Backward compatible with single-server setup

## Methods

1. `rabbitmq.Dial(url)` & `rabbitmq.DialConfig(url, config)` - creates connection with reconnect
2. **`rabbitmq.DialCluster(urls...)` & `rabbitmq.DialClusterConfig(urls, config)` - creates cluster connection with failover**
3. `connection.Channel()` - creates channel with reconnect
4. `connection.Close()` - clearly closes channel without reconnect
5. `channel.Qos()` - restore settings for channel
6. `channel.QueueDeclare()` & `channel.QueueDeclarePassive()` - restore autoDeleted queues
7. `channel.ExchangeDeclare()` & `channel.ExchangeDeclarePassive()` - restores autoDeleted exchanges
8. `channel.Close()` - clearly closes channel without reconnect

Another methods call through aliases with mutex, to avoid race condition

## How to change existing code

1. add import `import "github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq"`
2. Replace `amqp.Connection`/`amqp.Channel` with `rabbitmq.Connection`/`rabbitmq.Channel`!

## RabbitMQ Cluster Support

### Using DialCluster (Low-level API)

```go
import "github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq"

// Connect to RabbitMQ cluster with multiple nodes
conn, err := rabbitmq.DialCluster(
    "amqp://guest:guest@node1:5672/",
    "amqp://guest:guest@node2:5672/",
    "amqp://guest:guest@node3:5672/",
)
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

channel, err := conn.Channel()
// ... use channel as normal
```

### Using RmqClient (High-level API)

```go
import "github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq"

// Create client with cluster support
client := rabbitmq.NewRmqClient(&rabbitmq.ChannelOptions{
    ConnectionStrings: []string{
        "amqp://guest:guest@node1:5672/",
        "amqp://guest:guest@node2:5672/",
        "amqp://guest:guest@node3:5672/",
    },
    QueueName: "my-queue",
})
defer client.Close()

// The client will automatically failover to other nodes if the current node fails
```

### Backward Compatibility (Single Server)

The library maintains 100% backward compatibility with single-server setups:

```go
// Old code still works - using ConnectionString (single server)
client := rabbitmq.NewRmqClient(&rabbitmq.ChannelOptions{
    ConnectionString: "amqp://guest:guest@localhost:5672/",
    QueueName: "my-queue",
})
```

### Failover Behavior

- **Initial Connection**: Attempts to connect to nodes in the order provided
- **Reconnection**: Uses round-robin to try each cluster node in sequence
- **Automatic Failover**: If a node fails, automatically switches to the next available node
- **No Manual Intervention**: Failover happens transparently to your application

### Using Environment Variables (Convenience API)

For easier configuration from environment variables, use the `BuildClusterURLsFromEnv()` function:

```go
import "github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq"

// Build URLs from environment variables
// Reads: RMQ_HOST, RMQ_PORT, RMQ_USER, RMQ_PASSWORD, RMQ_VHOST
urls, err := rabbitmq.BuildClusterURLsFromEnv()
if err != nil {
    log.Fatal(err)
}

// Connect to cluster
conn, err := rabbitmq.DialCluster(urls...)
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

// Or use with RmqClient
client := rabbitmq.NewRmqClient(&rabbitmq.ChannelOptions{
    ConnectionStrings: urls,
    QueueName: "my-queue",
})
```

**Environment Variables:**

- `RMQ_HOST` (required) - Comma-separated hostnames/IPs (e.g., "node1,node2,node3")
- `RMQ_PORT` (optional) - Port number (default: "5672")
- `RMQ_USER` (optional) - Username (default: "guest")
- `RMQ_PASSWORD` (optional) - Password (default: "guest")
- `RMQ_VHOST` (optional) - Virtual host (default: "")

## Debug

You can set `rabbitmq.Debug = true` variable to view debug messages

## Settings

1. `rabbitmq.ReconnectDelay` determines time that app wait for new reconnect try, defaults to `time.Second * 3`

## Examples

### Close with reconnect

> go run examples/close_with_reconnect/main.go

after start, drop connection through RabbitMQ management panel on connection tabs, or restart RabbitMQ server

### Cluster with failover

> go run examples/cluster_example/main.go

This example demonstrates:

- Connecting to a RabbitMQ cluster
- Automatic failover when a node goes down
- Publishing and consuming messages in a cluster setup

**To test failover**: After starting the example, stop one of the RabbitMQ cluster nodes through the management panel. The connection will automatically failover to another node.

## Testing

### Running Tests with Real RabbitMQ Cluster

The test suite includes integration tests that connect to a real RabbitMQ cluster. To run these tests, configure your cluster connection using environment variables.

#### 1. Create a `.env` file

Create a `.env` file in the project root with your RabbitMQ cluster configuration:

```bash
# RabbitMQ Cluster Configuration

# Comma-separated list of IPs or hostnames (no ports)
RMQ_HOST=node1,node2,node3

# RabbitMQ Port (same for all nodes)
RMQ_PORT=5672

# RabbitMQ Credentials
RMQ_USER=guest
RMQ_PASSWORD=guest

# RabbitMQ Virtual Host (optional, defaults to /)
RMQ_VHOST=
```

**Example with real IPs:**

```bash
RMQ_HOST=192.168.1.10,192.168.1.11,192.168.1.12
RMQ_PORT=5672
RMQ_USER=admin
RMQ_PASSWORD=secret
RMQ_VHOST=production
```

#### 2. Run the tests

```bash
# Load environment variables and run all tests
export $(cat .env | xargs) && go test -v ./rabbitmq/

# Run specific tests
export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestDial
export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestCluster

# Run with race detection
export $(cat .env | xargs) && go test -v -race ./rabbitmq/

# Run with coverage
export $(cat .env | xargs) && go test -v -cover ./rabbitmq/
```

#### Tests Included

- ✅ **Single URL Connection** - Backward compatibility test
- ✅ **Cluster Multi-URL** - Tests connection to all cluster nodes
- ✅ **Variadic Parameters** - Tests flexible API usage
- ✅ **Custom Config** - Tests AMQP config with cluster
- ✅ **Round-robin Failover** - Tests connection cycling logic
- ✅ **Thread Safety** - Tests concurrent access
- ✅ **Full Integration** - End-to-end cluster connection test

**Note**: Tests will automatically skip if `RMQ_HOST` is not set. To run tests without a real cluster, the unit tests (round-robin logic, struct validation, etc.) will still execute.

### Example Test Output

```bash
$ export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestDial
=== RUN   TestDialSingleURL
    connection_test.go:66: Successfully connected to: amqp://user:***@node1:5672/
--- PASS: TestDialSingleURL (0.10s)
=== RUN   TestDialClusterMultipleURLs
    connection_test.go:92: Successfully connected to cluster with 3 nodes
--- PASS: TestDialClusterMultipleURLs (0.09s)
=== RUN   TestDialClusterVariadic
    connection_test.go:114: Successfully tested variadic parameter support
--- PASS: TestDialClusterVariadic (0.08s)
PASS
ok      github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq 0.840s
```

### Testing Reconnection and Failover

To test automatic reconnection when a node fails:

```bash
# Run the manual failover test
export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestClusterReconnectionOnFailure
```

**During the test:**

1. The test will connect to your cluster and display which node it's connected to
2. You'll have 30 seconds to manually stop that RabbitMQ node
3. The test will verify automatic reconnection to another node
4. The test will confirm the connection still works after failover

**Example output:**

```
=== RUN   TestClusterReconnectionOnFailure
    reconnection_test.go:25: Testing reconnection with 3 cluster nodes
    reconnection_test.go:27:   Node 1: amqp://user:***@192.168.1.10:5672/
    reconnection_test.go:27:   Node 2: amqp://user:***@192.168.1.11:5672/
    reconnection_test.go:27:   Node 3: amqp://user:***@192.168.1.12:5672/
    reconnection_test.go:38: Initial connection to node index: 0
    reconnection_test.go:56: ✓ Initial connection established and queue created
    reconnection_test.go:60: MANUAL TEST INSTRUCTIONS:
    reconnection_test.go:61: 1. The connection is currently on node 0
    reconnection_test.go:62: 2. Stop that RabbitMQ node now (you have 30 seconds)
    reconnection_test.go:63: 3. The test will verify automatic reconnection
    reconnection_test.go:70: ✓ Connection close detected
    reconnection_test.go:74: Waiting for automatic reconnection...
    reconnection_test.go:82: ✓ Reconnected to node index: 1
    reconnection_test.go:100: ✓ Successfully created queue after reconnection
--- PASS: TestClusterReconnectionOnFailure (6.23s)
PASS
```

**Automated reconnection tests** (no manual intervention required):

```bash
# Test round-robin reconnection logic
go test -v ./rabbitmq/ -run TestClusterReconnectionCycle

# Test connection state management
export $(cat .env | xargs) && go test -v ./rabbitmq/ -run TestConnectionStateAfterClose
```
