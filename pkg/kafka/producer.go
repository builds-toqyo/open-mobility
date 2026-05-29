package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

// Producer wraps Kafka producer functionality
type Producer struct {
	client *kgo.Client
	logger *zap.Logger
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers []string, logger *zap.Logger) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ProducerBatchMaxBytes(1000000), // 1MB batches
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka client: %w", err)
	}

	return &Producer{
		client: client,
		logger: logger,
	}, nil
}

// Close closes the producer
func (p *Producer) Close() error {
	p.client.Close()
	return nil
}

// PublishMessage publishes a message to a topic
func (p *Producer) PublishMessage(ctx context.Context, topic string, key string, message interface{}) error {
	var value []byte
	var err error

	// Try to marshal as JSON first
	if msgBytes, ok := message.([]byte); ok {
		value = msgBytes
	} else {
		value, err = json.Marshal(message)
		if err != nil {
			return fmt.Errorf("failed to marshal message: %w", err)
		}
	}

	record := &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	}

	p.client.Produce(ctx, record, func(record *kgo.Record, err error) {
		if err != nil {
			p.logger.Error("Failed to produce message",
				zap.String("topic", topic),
				zap.String("key", key),
				zap.Error(err))
		} else {
			p.logger.Debug("Message produced successfully",
				zap.String("topic", topic),
				zap.String("key", key),
				zap.Int("partition", int(record.Partition)),
				zap.Int64("offset", record.Offset))
		}
	})

	return nil
}

// PublishEvent publishes an event message
func (p *Producer) PublishEvent(ctx context.Context, eventType string, eventID string, data interface{}) error {
	event := map[string]interface{}{
		"event_id":   eventID,
		"event_type": eventType,
		"timestamp":  fmt.Sprintf("%d", time.Now().UnixMilli()),
		"data":       data,
	}

	return p.PublishMessage(ctx, "events", eventID, event)
}

// PublishLocationUpdate publishes a location update
func (p *Producer) PublishLocationUpdate(ctx context.Context, driverID string, location LocationUpdate) error {
	return p.PublishMessage(ctx, "location.raw", driverID, location)
}

// PublishRideEvent publishes a ride lifecycle event
func (p *Producer) PublishRideEvent(ctx context.Context, rideID string, event RideEvent) error {
	return p.PublishMessage(ctx, "ride.events", rideID, event)
}

// PublishNotification publishes a notification
func (p *Producer) PublishNotification(ctx context.Context, notificationID string, notification Notification) error {
	return p.PublishMessage(ctx, "notifications", notificationID, notification)
}

// PublishSOSAlert publishes an SOS alert
func (p *Producer) PublishSOSAlert(ctx context.Context, sosID string, sosAlert SOSAlert) error {
	return p.PublishMessage(ctx, "sos.alerts", sosID, sosAlert)
}

// LocationUpdate represents a location update message
type LocationUpdate struct {
	DriverID  string  `json:"driver_id"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Accuracy  float64 `json:"accuracy"`
	Heading   float64 `json:"heading"`
	Speed     float64 `json:"speed"`
	Timestamp int64   `json:"timestamp"`
}

// RideEvent represents a ride lifecycle event
type RideEvent struct {
	RideID    string                 `json:"ride_id"`
	Status    string                 `json:"status"`
	DriverID  string                 `json:"driver_id,omitempty"`
	RiderID   string                 `json:"rider_id"`
	Timestamp int64                  `json:"timestamp"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// Notification represents a notification message
type Notification struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	Recipient string                 `json:"recipient"`
	Title     string                 `json:"title"`
	Body      string                 `json:"body"`
	Data      map[string]interface{} `json:"data"`
	Priority  string                 `json:"priority"`
	Timestamp int64                  `json:"timestamp"`
}

// SOSAlert represents an SOS alert message
type SOSAlert struct {
	ID          string                 `json:"id"`
	RideID      string                 `json:"ride_id"`
	DriverID    string                 `json:"driver_id"`
	RiderID     string                 `json:"rider_id"`
	TriggeredBy string                 `json:"triggered_by"`
	Latitude    float64                `json:"latitude"`
	Longitude   float64                `json:"longitude"`
	Timestamp   int64                  `json:"timestamp"`
	Status      string                 `json:"status"`
	Metadata    map[string]interface{} `json:"metadata"`
}

// Ping checks if the producer is healthy
func (p *Producer) Ping(ctx context.Context) error {
	return p.client.Ping(ctx)
}
