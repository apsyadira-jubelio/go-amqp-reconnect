package rabbitmq

import (
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/streadway/amqp"
)

var Debug bool
var ReconnectDelay = time.Second * 3

type Connection struct {
	*amqp.Connection
	closed          int32
	mutex           *sync.Mutex
	urls            []string // All connection URLs for cluster support
	currentURLIndex int      // Index of currently connected URL
}

// DialConfig creates a connection with custom config. For cluster support with multiple URLs, use DialClusterConfig.
func DialConfig(url string, config amqp.Config) (*Connection, error) {
	return dialClusterConfig([]string{url}, config)
}

// DialClusterConfig creates a connection to a RabbitMQ cluster with multiple URLs and custom config.
// Connections will be attempted in round-robin fashion for failover.
func DialClusterConfig(urls []string, config amqp.Config) (*Connection, error) {
	if len(urls) == 0 {
		return nil, amqp.ErrClosed
	}
	return dialClusterConfig(urls, config)
}

// dialClusterConfig is the internal implementation for cluster connection with config.
func dialClusterConfig(urls []string, config amqp.Config) (*Connection, error) {
	var conn *amqp.Connection
	var err error
	var connectedIndex int

	// Try to connect to each URL in round-robin fashion
	for i := 0; i < len(urls); i++ {
		conn, err = amqp.DialConfig(urls[i], config)
		if err == nil {
			connectedIndex = i
			debugf("connected to %s", urls[i])
			break
		}
		debugf("failed to connect to %s: %v", urls[i], err)
	}

	if conn == nil {
		return nil, err
	}

	c := &Connection{
		Connection:      conn,
		mutex:           &sync.Mutex{},
		urls:            urls,
		currentURLIndex: connectedIndex,
	}

	go func() {
		for {
			reason, ok := <-c.Connection.NotifyClose(make(chan *amqp.Error))
			// exit this goroutine if closed by developer
			if !ok {
				debugf("connection closed")
				break
			}

			debugf("connection closed, reason: %s", reason)

			for {
				// wait for reconnect
				time.Sleep(ReconnectDelay)

				// Try all URLs in round-robin fashion
				var newConn *amqp.Connection
				var reconnectErr error
				connected := false

				for i := 0; i < len(c.urls); i++ {
					// Get next URL index in round-robin
					c.mutex.Lock()
					c.currentURLIndex = (c.currentURLIndex + 1) % len(c.urls)
					nextURL := c.urls[c.currentURLIndex]
					c.mutex.Unlock()

					newConn, reconnectErr = amqp.DialConfig(nextURL, config)
					if reconnectErr == nil {
						connected = true
						debugf("reconnected to %s", nextURL)
						break
					}
					debugf("reconnect failed to %s, err: %v", nextURL, reconnectErr)
				}

				if !connected {
					debugf("failed to reconnect to any URL, retrying...")
					continue
				}

				c.mutex.Lock()
				c.Connection = newConn
				c.mutex.Unlock()

				debugf("reconnect success")
				break
			}
		}
	}()

	return c, nil
}

// Dial creates a connection to a single RabbitMQ server. For cluster support, use DialCluster.
func Dial(url string) (*Connection, error) {
	return dialClusterConfig([]string{url}, amqp.Config{})
}

// DialCluster creates a connection to a RabbitMQ cluster with multiple URLs.
// Connections will be attempted in round-robin fashion for failover.
// This function accepts variadic parameters for convenience:
//   - DialCluster(url1, url2, url3) for multiple URLs
//   - DialCluster(url) for a single URL (backward compatible)
func DialCluster(urls ...string) (*Connection, error) {
	if len(urls) == 0 {
		return nil, amqp.ErrClosed
	}
	return dialClusterConfig(urls, amqp.Config{})
}

func (c *Connection) Channel() (*Channel, error) {
	defer c.mutex.Unlock()
	c.mutex.Lock()

	ch, err := c.Connection.Channel()
	if err != nil {
		return nil, err
	}

	channel := &Channel{
		Channel: ch,
		mutex:   &sync.Mutex{},
	}

	go func() {
		for {
			reason, ok := <-channel.Channel.NotifyClose(make(chan *amqp.Error))
			// exit this goroutine if closed by developer
			if !ok || channel.isClosed() {
				debugf("channel closed")
				channel.Close() // close again, ensure closed flag set when connection closed
				break
			}
			debugf("channel closed, reason: %v", reason)

			// reconnect if not closed by developer
			for {
				// wait 1s for connection reconnect
				time.Sleep(ReconnectDelay) // Retry interval: Exponential backoff #2

				if c.Connection.IsClosed() {
					debugf("channel recreate failed, connection still closed")
					continue
				}

				ch, err := c.Connection.Channel()
				if err != nil {
					debugf("channel recreate failed, err: %s", err)
					continue
				}

				// We need to apply Qos settings assigned with this channel
				if channel.qos.applied {
					err := ch.Qos(channel.qos.prefetchCount, channel.qos.prefetchSize, channel.qos.global)

					if err != nil {
						ch.Close()
						debugf("channel recreate failed, unable to restore qos settings, err: %s (prefetch_count: %d; prefetch_size: %d; global: %t)", err, channel.qos.prefetchCount, channel.qos.prefetchSize, channel.qos.global)
						continue
					}

					debugf("qos restored (prefetch_count: %d; prefetch_size: %d; global: %t)", channel.qos.prefetchCount, channel.qos.prefetchSize, channel.qos.global)
				}

				// We need to restore auto deleted queues created with this channel

				queuesRestored := true

				for _, q := range channel.autoDeletedQueues {
					if q.passive {
						_, err = ch.QueueDeclarePassive(q.name, q.durable, q.autoDelete, q.exclusive, q.noWait, q.args)
					} else {
						_, err = ch.QueueDeclare(q.name, q.durable, q.autoDelete, q.exclusive, q.noWait, q.args)
					}

					if err != nil {
						debugf("channel recreate failed, unable to restore auto deleted queue, err: %v (name: %s; durable: %t; auto_delete: %t; exclusive: %t; no_wait: %t; passive: %t)", err, q.name, q.durable, q.autoDelete, q.exclusive, q.noWait, q.passive)
						queuesRestored = false
						break
					}

					debugf("queue restored (name: %s; durable: %t; auto_delete: %t; exclusive: %t; no_wait: %t; passive: %t)", q.name, q.durable, q.autoDelete, q.exclusive, q.noWait, q.passive)
				}

				if !queuesRestored {
					ch.Close()
					continue
				}

				exchangesRestored := true

				for _, e := range channel.autoDeletedExchanges {
					if e.passive {
						err = ch.ExchangeDeclarePassive(e.name, e.kind, e.durable, e.autoDelete, e.internal, e.noWait, e.args)
					} else {
						err = ch.ExchangeDeclare(e.name, e.kind, e.durable, e.autoDelete, e.internal, e.noWait, e.args)
					}

					if err != nil {
						debugf("channel recreate failed, unable to restore auto deleted exchange, err: %v (name: %s; kind: %s; durable: %t; auto_delete: %t; internal: %t; no_wait: %t)", err, e.name, e.kind, e.durable, e.autoDelete, e.internal, e.noWait)
						exchangesRestored = false
						break
					}

					debugf("exchange restored (name: %s; kind: %s; durable: %t; auto_delete: %t; internal: %t; no_wait: %t)", e.name, e.kind, e.durable, e.autoDelete, e.internal, e.noWait)
				}

				if !exchangesRestored {
					ch.Close()
					continue
				}

				bindingsRestored := true

				for _, b := range channel.autoDeletedQueueBindings {
					if err := ch.QueueBind(b.queueName, b.key, b.exchangeName, b.noWait, b.args); err != nil {
						debugf("channel recreate failed, unable to restore auto deleted queue or exchange binding, err: %v", err)
						bindingsRestored = false
						break
					}
				}

				if !bindingsRestored {
					ch.Close()
					continue
				}

				channel.mutex.Lock()
				channel.Channel = ch // Concurrency?
				channel.mutex.Unlock()

				debugf("channel recreate success")

				break
			}
		}

	}()

	return channel, nil
}

func (c *Connection) Close() error {
	defer c.mutex.Unlock()
	c.mutex.Lock()

	if c.isClosed() {
		return amqp.ErrClosed
	}

	atomic.StoreInt32(&c.closed, 1)

	return c.Connection.Close()
}

func (c *Connection) LocalAddr() net.Addr {
	defer c.mutex.Unlock()
	c.mutex.Lock()
	return c.Connection.LocalAddr()
}

func (c *Connection) ConnectionState() tls.ConnectionState {
	defer c.mutex.Unlock()
	c.mutex.Lock()
	return c.Connection.ConnectionState()
}

func (c *Connection) NotifyClose(receiver chan *amqp.Error) chan *amqp.Error {
	defer c.mutex.Unlock()
	c.mutex.Lock()
	return c.Connection.NotifyClose(receiver)
}

func (c *Connection) NotifyBlocked(receiver chan amqp.Blocking) chan amqp.Blocking {
	defer c.mutex.Unlock()
	c.mutex.Lock()
	return c.Connection.NotifyBlocked(receiver)
}

func (c *Connection) IsClosed() bool {
	defer c.mutex.Unlock()
	c.mutex.Lock()
	return c.Connection.IsClosed()
}

func (c *Connection) isClosed() bool {
	return atomic.LoadInt32(&c.closed) == 1
}
