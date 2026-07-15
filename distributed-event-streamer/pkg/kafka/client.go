package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// Client handles Kafka connections, topic orchestration, and health checks
type Client struct {
	Brokers []string
}

// NewClient instantiates a new Kafka administration client
func NewClient(brokers []string) *Client {
	if len(brokers) == 0 {
		brokers = []string{"localhost:9092"}
	}
	return &Client{Brokers: brokers}
}

// EnsureTopic verifies topic existence, creating it if missing with defined partitions
func (c *Client) EnsureTopic(ctx context.Context, topic string, partitions int, replicationFactor int) error {
	// Attempt to connect to first broker
	conn, err := kafka.Dial("tcp", c.Brokers[0])
	if err != nil {
		return fmt.Errorf("failed to connect to broker %s: %w", c.Brokers[0], err)
	}
	defer conn.Close()

	// Locate the broker controller responsible for partitions/topics management
	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("failed to find controller: %w", err)
	}

	// Dial the controller broker specifically
	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	controllerConn, err := kafka.Dial("tcp", controllerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to controller at %s: %w", controllerAddr, err)
	}
	defer controllerConn.Close()

	// Check if topic already exists to prevent unnecessary recreate attempt
	partitionsInfo, err := conn.ReadPartitions(topic)
	if err == nil && len(partitionsInfo) > 0 {
		// Topic exists
		return nil
	}

	// Define topic setup config
	topicConfig := kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	}

	// Request the controller to create the topic
	err = controllerConn.CreateTopics(topicConfig)
	if err != nil {
		// Check if error is simply "Topic Already Exists" due to race condition
		var tErr kafka.TopicError
		if errors.As(err, &tErr) && tErr.Err == kafka.UnknownRule { // kafka-go maps already exists error code
			return nil
		}
		// Try string matching if the structured error isn't fully resolved
		if err.Error() == "Topic Already Exists" || errors.Is(err, kafka.TopicAlreadyExists) {
			return nil
		}
		return fmt.Errorf("failed to create topic '%s': %w", topic, err)
	}

	return nil
}

// GetWriter returns a configured, production-ready writer for publishing messages
func (c *Client) GetWriter(topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(c.Brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{}, // Dynamic balancing across partitions
		MaxAttempts:  5,
		WriteTimeout: 10 * time.Second,
		RequiredAcks: kafka.RequireAll, // Ensure write consistency (commits on all in-sync replicas)
		Async:        false,            // Sync writes by default for absolute consistency verification
	}
}

// GetReader returns a configured consumer group reader for streaming messages
func (c *Client) GetReader(topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:          c.Brokers,
		GroupID:          groupID,
		Topic:            topic,
		MinBytes:         10e3, // 10KB
		MaxBytes:         10e6, // 10MB
		MaxWait:          1 * time.Second,
		CommitInterval:   time.Second, // Autocommit offsets every second
		StartOffset:      kafka.LastOffset,
		ReadBackoffMin:   100 * time.Millisecond,
		ReadBackoffMax:   1 * time.Second,
	})
}

// HealthCheck verifies connectivity to broker cluster and returns active configuration info
func (c *Client) HealthCheck(ctx context.Context) (map[string]interface{}, error) {
	conn, err := kafka.DialContext(ctx, "tcp", c.Brokers[0])
	if err != nil {
		return nil, fmt.Errorf("failed to connect to cluster: %w", err)
	}
	defer conn.Close()

	brokers, err := conn.Brokers()
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve brokers list: %w", err)
	}

	brokerAddresses := make([]string, len(brokers))
	for i, b := range brokers {
		brokerAddresses[i] = fmt.Sprintf("%s:%d", b.Host, b.Port)
	}

	healthInfo := map[string]interface{}{
		"status":          "healthy",
		"connected_to":    c.Brokers[0],
		"cluster_brokers": brokerAddresses,
	}
	return healthInfo, nil
}
