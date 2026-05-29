package notification_dispatcher

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/builds-toqyo/open-mobility/pkg/tile38"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	tile38  *tile38.Client
	kafka   *kgo.Client
	httpSrv *http.Server
}

type Notification struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"` // fcm, sms, websocket
	Recipient string                 `json:"recipient"`
	Title     string                 `json:"title"`
	Body      string                 `json:"body"`
	Data      map[string]interface{} `json:"data"`
	Priority  string                 `json:"priority"` // high, normal, low
	CreatedAt time.Time              `json:"created_at"`
	SentAt    *time.Time             `json:"sent_at,omitempty"`
	Status    string                 `json:"status"` // pending, sent, failed
}

type Tile38WebhookEvent struct {
	Collection string                 `json:"collection"`
	Key        string                 `json:"key"`
	Event      string                 `json:"event"` // set, del, drop
	Object     map[string]interface{} `json:"object"`
	Timestamp  int64                  `json:"timestamp"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	return &Service{
		config: cfg,
		logger: logger,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting notification dispatcher service")

	// Initialize Tile38 client
	tile38Client, err := tile38.New(s.config.Tile38.Host, s.config.Tile38.Port)
	if err != nil {
		return fmt.Errorf("failed to connect to Tile38: %w", err)
	}
	s.tile38 = tile38Client
	defer tile38Client.Close()

	// Initialize Kafka consumer
	kafkaClient, err := kgo.NewClient(
		kgo.SeedBrokers(s.config.Kafka.Brokers...),
		kgo.ConsumerGroup("notification-dispatcher"),
		kgo.ConsumeTopics("ride.events", "driver.notifications"),
		kgo.AutoCommitMarks(),
	)
	if err != nil {
		return fmt.Errorf("failed to create Kafka client: %w", err)
	}
	s.kafka = kafkaClient
	defer kafkaClient.Close()

	// Setup HTTP server for webhooks
	router := s.setupRouter()
	s.httpSrv = &http.Server{
		Addr:    fmt.Sprintf(":%d", s.config.Server.Port),
		Handler: router,
	}

	// Start HTTP server
	go func() {
		s.logger.Info("Starting HTTP server", zap.Int("port", s.config.Server.Port))
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("HTTP server failed", zap.Error(err))
		}
	}()

	// Start Kafka consumer
	go func() {
		if err := s.consumeEvents(ctx); err != nil {
			s.logger.Error("Kafka consumer failed", zap.Error(err))
		}
	}()

	s.logger.Info("Notification dispatcher service initialized successfully")

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down notification dispatcher")

	// Graceful shutdown
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
		s.logger.Error("Error shutting down HTTP server", zap.Error(err))
	}

	return ctx.Err()
}

func (s *Service) setupRouter() *chi.Mux {
	r := chi.NewRouter()

	// Middleware
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(60 * time.Second))

	// Routes
	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/webhook/tile38", s.handleTile38Webhook)
		r.Post("/send", s.sendNotification)
		r.Get("/notifications", s.listNotifications)
		r.Get("/health", s.healthCheckHandler)
	})

	return r
}

func (s *Service) handleTile38Webhook(w http.ResponseWriter, r *http.Request) {
	var event Tile38WebhookEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "Invalid webhook payload", http.StatusBadRequest)
		return
	}

	s.logger.Info("Received Tile38 webhook",
		zap.String("collection", event.Collection),
		zap.String("key", event.Key),
		zap.String("event", event.Event))

	// Process webhook event
	if err := s.processTile38Event(event); err != nil {
		s.logger.Error("Failed to process Tile38 event", zap.Error(err))
		http.Error(w, "Failed to process event", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "processed",
		"event":  event.Event,
	})
}

func (s *Service) processTile38Event(event Tile38WebhookEvent) error {
	switch event.Event {
	case "set":
		return s.handleLocationUpdate(event)
	case "del":
		return s.handleLocationRemoval(event)
	default:
		s.logger.Debug("Unhandled Tile38 event", zap.String("event", event.Event))
		return nil
	}
}

func (s *Service) handleLocationUpdate(event Tile38WebhookEvent) error {
	// Extract driver ID from key (format: drv:{driver_id})
	driverID := event.Key
	if len(driverID) > 4 && driverID[:4] == "drv:" {
		driverID = driverID[4:]
	}

	// Check if this is a pickup arrival event
	if s.isPickupArrival(event) {
		notification := Notification{
			ID:        fmt.Sprintf("pickup_%s_%d", driverID, time.Now().Unix()),
			Type:      "fcm",
			Recipient: driverID,
			Title:     "Driver Arrived!",
			Body:      "Your driver has arrived at the pickup location",
			Data: map[string]interface{}{
				"driver_id": driverID,
				"event":     "pickup_arrival",
			},
			Priority:  "high",
			CreatedAt: time.Now(),
			Status:    "pending",
		}

		return s.sendNotificationInternal(notification)
	}

	return nil
}

func (s *Service) isPickupArrival(event Tile38WebhookEvent) bool {
	// In a real implementation, this would check if the driver is within pickup radius
	// For now, we'll mock this logic
	return false // Simplified for demo
}

func (s *Service) handleLocationRemoval(event Tile38WebhookEvent) error {
	// Handle driver going offline
	driverID := event.Key
	if len(driverID) > 4 && driverID[:4] == "drv:" {
		driverID = driverID[4:]

		// Notify relevant parties that driver went offline
		s.logger.Info("Driver went offline",
			zap.String("driver_id", driverID))
	}

	return nil
}

func (s *Service) sendNotification(w http.ResponseWriter, r *http.Request) {
	var notification Notification
	if err := json.NewDecoder(r.Body).Decode(&notification); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	notification.ID = fmt.Sprintf("notif_%d", time.Now().Unix())
	notification.CreatedAt = time.Now()
	notification.Status = "pending"

	if err := s.sendNotificationInternal(notification); err != nil {
		s.logger.Error("Failed to send notification", zap.Error(err))
		http.Error(w, "Failed to send notification", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(notification)
}

func (s *Service) sendNotificationInternal(notification Notification) error {
	switch notification.Type {
	case "fcm":
		return s.sendFCMNotification(notification)
	case "sms":
		return s.sendSMSNotification(notification)
	case "websocket":
		return s.sendWebSocketNotification(notification)
	default:
		return fmt.Errorf("unsupported notification type: %s", notification.Type)
	}
}

func (s *Service) sendFCMNotification(notification Notification) error {
	// In a real implementation, this would use Firebase Cloud Messaging
	// For now, we'll mock the FCM client
	
	s.logger.Info("Sending FCM notification",
		zap.String("notification_id", notification.ID),
		zap.String("recipient", notification.Recipient),
		zap.String("title", notification.Title))

	// Mock FCM send
	time.Sleep(100 * time.Millisecond) // Simulate network call
	
	// Update notification status
	now := time.Now()
	notification.SentAt = &now
	notification.Status = "sent"

	// Publish to Kafka for tracking
	message := map[string]interface{}{
		"notification_id": notification.ID,
		"type":           "fcm",
		"recipient":      notification.Recipient,
		"status":         "sent",
		"sent_at":        now.Unix(),
	}

	record := &kgo.Record{
		Topic: "notifications.sent",
		Value: []byte(fmt.Sprintf("%v", message)),
	}
	s.kafka.Produce(context.Background(), record, nil)

	return nil
}

func (s *Service) sendSMSNotification(notification Notification) error {
	// In a real implementation, this would use an SMS service like Twilio
	s.logger.Info("Sending SMS notification",
		zap.String("notification_id", notification.ID),
		zap.String("recipient", notification.Recipient),
		zap.String("body", notification.Body))

	// Mock SMS send
	time.Sleep(200 * time.Millisecond) // Simulate network call

	now := time.Now()
	notification.SentAt = &now
	notification.Status = "sent"

	return nil
}

func (s *Service) sendWebSocketNotification(notification Notification) error {
	// In a real implementation, this would send via WebSocket connection
	s.logger.Info("Sending WebSocket notification",
		zap.String("notification_id", notification.ID),
		zap.String("recipient", notification.Recipient))

	// Mock WebSocket send
	time.Sleep(50 * time.Millisecond)

	now := time.Now()
	notification.SentAt = &now
	notification.Status = "sent"

	return nil
}

func (s *Service) listNotifications(w http.ResponseWriter, r *http.Request) {
	// In a real implementation, this would query from database
	notifications := []Notification{
		{
			ID:        "notif_1",
			Type:      "fcm",
			Recipient: "user_123",
			Title:     "Driver Arrived!",
			Body:      "Your driver has arrived",
			Status:    "sent",
			CreatedAt: time.Now().Add(-1 * time.Hour),
		},
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"notifications": notifications,
		"count":         len(notifications),
	})
}

func (s *Service) consumeEvents(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			fetches := s.kafka.PollFetches(ctx)
			if fetches.IsClientClosed() {
				return fmt.Errorf("kafka client closed")
			}

			iter := fetches.RecordIter()
			for !iter.Done() {
				record := iter.Next()
				s.logger.Info("Received event",
					zap.String("topic", record.Topic),
					zap.String("value", string(record.Value)))

				// Process event
				if err := s.processKafkaEvent(record.Topic, record.Value); err != nil {
					s.logger.Error("Failed to process Kafka event",
						zap.String("topic", record.Topic),
						zap.Error(err))
				}
			}
		}
	}
}

func (s *Service) processKafkaEvent(topic string, value []byte) error {
	switch topic {
	case "ride.events":
		return s.processRideEvent(value)
	case "driver.notifications":
		return s.processDriverNotification(value)
	default:
		s.logger.Debug("Unhandled Kafka topic", zap.String("topic", topic))
		return nil
	}
}

func (s *Service) processRideEvent(value []byte) error {
	// Process ride state change events
	s.logger.Info("Processing ride event", zap.String("value", string(value)))
	return nil
}

func (s *Service) processDriverNotification(value []byte) error {
	// Process driver notification requests
	s.logger.Info("Processing driver notification", zap.String("value", string(value)))
	return nil
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"service": "notification-dispatcher",
		"timestamp": time.Now().Unix(),
	})
}

func (s *Service) HealthCheck() error {
	// Check Tile38 connection
	if _, err := s.tile38.Do("PING"); err != nil {
		return fmt.Errorf("Tile38 health check failed: %w", err)
	}

	// Check Kafka connection
	if err := s.kafka.Ping(context.Background()); err != nil {
		return fmt.Errorf("Kafka health check failed: %w", err)
	}

	return nil
}
