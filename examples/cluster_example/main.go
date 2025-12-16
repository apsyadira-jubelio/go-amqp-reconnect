package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apsyadira-jubelio/go-amqp-reconnect/rabbitmq"
	"github.com/gammazero/workerpool"
	"github.com/streadway/amqp"
)

func main() {
	// Enable debug logging to see connection events
	rabbitmq.Debug = true

	// Build cluster URLs from environment variables
	// Uses: RMQ_HOST, RMQ_PORT, RMQ_USER, RMQ_PASSWORD, RMQ_VHOST
	clusterURLs, err := rabbitmq.BuildClusterURLsFromEnv()
	if err != nil {
		log.Fatalf("Failed to build cluster URLs from environment: %v", err)
	}

	log.Printf("Loaded %d RabbitMQ hosts from environment variables", len(clusterURLs))

	// Create RmqClient with cluster support
	rmqClient := rabbitmq.NewRmqClient(&rabbitmq.ChannelOptions{
		ConnectionStrings: clusterURLs, // Use ConnectionStrings for cluster
		QueueName:         "test-cluster-queue",
	})

	// Configure queue settings
	queueName := "test-cluster-queue"
	queueTTL := 1500000
	queueDurable := true
	queueExchange := "test-cluster-exchange"
	deadQueue := "test-cluster-dead-queue"
	deadExchange := "test-cluster-dead-exchange"
	deadQueueDurable := false
	deadQueueTTL := 1500000

	err = rmqClient.OpenChannel(&rabbitmq.ChannelOptions{
		ConnectionStrings:    clusterURLs,
		QueueName:            queueName,
		QueueTTL:             queueTTL,
		QueueDurable:         queueDurable,
		QueueExchange:        queueExchange,
		DeadQueue:            deadQueue,
		DeadExchange:         deadExchange,
		DeadQueueDurable:     deadQueueDurable,
		DeadQueueTTL:         deadQueueTTL,
		QueueRoutingKey:      queueName,
		QueueExchangeDurable: true,
	})

	if err != nil {
		log.Fatalf("Failed to open channel: %v", err)
	}

	log.Println("Connected to RabbitMQ cluster")
	log.Println("Cluster nodes:", clusterURLs)
	log.Println("The connection will automatically failover to other nodes if the current node fails")

	// Start producer goroutine
	go func() {
		for {
			err := rmqClient.SendMessage(map[string]interface{}{
				"message":   "Hello from cluster",
				"timestamp": time.Now().Unix(),
			},
				queueName,
				amqp.Publishing{
					ContentType: "application/json",
				})

			if err != nil {
				log.Printf("Failed to publish message: %v", err)
			} else {
				log.Println("Published message to cluster queue")
			}

			time.Sleep(time.Second * 2)
		}
	}()

	// Create a context that is cancelled on system interrupt or SIGTERM signal
	ctx, closeCtx := context.WithCancel(context.Background())
	defer closeCtx()

	consumerDone := make(chan bool, 1)

	// Create a worker pool with a specified number of workers
	wp := workerpool.New(5)
	defer wp.Stop()

	// Start consumer goroutine
	go func() {
		d, err := rmqClient.Consume()
		if err != nil {
			log.Panic(err)
		}

		log.Println("Started consuming messages from cluster queue")

		for {
			stop := false

			select {
			case <-ctx.Done():
				stop = true
			case msg := <-d:
				wp.Submit(func() {
					log.Printf("Received message: %s", string(msg.Body))
					// Acknowledge the message
					msg.Ack(false)
				})
			}

			if stop {
				break
			}
		}

		consumerDone <- true
	}()

	signals := make(chan os.Signal, 1)
	done := make(chan bool, 1)

	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		s := <-signals
		log.Printf("Received signal: %v", s)
		log.Println("Shutting down gracefully...")
		closeCtx()

		<-consumerDone
		rmqClient.Close()

		done <- true
	}()

	log.Println("Application running. Try stopping one of the RabbitMQ nodes to see failover in action.")
	log.Println("Press Ctrl+C to stop.")
	<-done
	wp.StopWait()
	log.Println("Application stopped")
}
