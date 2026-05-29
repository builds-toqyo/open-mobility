package beckn_gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/builds-toqyo/open-mobility/pkg/config"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

type Service struct {
	config  *config.Config
	logger  *zap.Logger
	httpSrv *http.Server
	privKey ed25519.PrivateKey
	pubKey  ed25519.PublicKey
}

type BecknContext struct {
	Domain      string `json:"domain"`
	Country     string `json:"country"`
	City        string `json:"city"`
	Action      string `json:"action"`
	CoreVersion string `json:"core_version"`
	BppID       string `json:"bpp_id"`
	BppURI      string `json:"bpp_uri"`
	Timestamp   string `json:"timestamp"`
	MessageID   string `json:"message_id"`
	Transaction string `json:"transaction_id"`
}

type BecknMessage struct {
	Context BecknContext           `json:"context"`
	Message map[string]interface{} `json:"message"`
}

type BecknResponse struct {
	Context BecknContext `json:"context"`
	Error   *BecknError  `json:"error,omitempty"`
	Message interface{}  `json:"message,omitempty"`
}

type BecknError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func NewService(cfg *config.Config, logger *zap.Logger) *Service {
	// Generate Ed25519 key pair for Beckn signing
	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		logger.Fatal("Failed to generate Ed25519 key pair", zap.Error(err))
	}

	return &Service{
		config:  cfg,
		logger:  logger,
		privKey: privKey,
		pubKey:  pubKey,
	}
}

func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("Starting Beckn gateway service")

	// Setup HTTP server
	router := s.setupRouter()
	s.httpSrv = &http.Server{
		Addr:    fmt.Sprintf(":%d", s.config.Server.Port),
		Handler: s.signingMiddleware(router),
	}

	// Start HTTP server
	go func() {
		s.logger.Info("Starting Beckn gateway HTTP server", zap.Int("port", s.config.Server.Port))
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Error("HTTP server failed", zap.Error(err))
		}
	}()

	s.logger.Info("Beckn gateway service initialized successfully")
	s.logger.Info("Public key for verification", zap.String("public_key", hex.EncodeToString(s.pubKey)))

	<-ctx.Done()
	s.logger.Info("Context cancelled, shutting down Beckn gateway")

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

	// Beckn API endpoints
	r.Route("/", func(r chi.Router) {
		r.Post("/search", s.handleSearch)
		r.Post("/select", s.handleSelect)
		r.Post("/init", s.handleInit)
		r.Post("/confirm", s.handleConfirm)
		r.Post("/status", s.handleStatus)
		r.Post("/track", s.handleTrack)
	})

	// Health check
	r.Get("/health", s.healthCheckHandler)

	return r
}

func (s *Service) signingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// In a real implementation, this would verify Ed25519 signatures
		// For now, we'll just log and continue
		s.logger.Debug("Processing Beckn request",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.String("authorization", r.Header.Get("Authorization")))

		next.ServeHTTP(w, r)
	})
}

func (s *Service) handleSearch(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn search request",
		zap.String("transaction_id", req.Context.Transaction),
		zap.String("message_id", req.Context.MessageID))

	// Process search request
	response := s.processSearchRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processSearchRequest(req BecknMessage) BecknResponse {
	// Mock search results
	searchResponse := map[string]interface{}{
		"catalog": map[string]interface{}{
			"bpp/descriptor": map[string]interface{}{
				"name":   "Open Mobility Platform",
				"symbol": "omp",
			},
			"bpp/fulfillments": []map[string]interface{}{
				{
					"id":   "fulfillment_1",
					"type": "RIDE_HAILING",
					"vehicle": map[string]interface{}{
						"category": "CAR",
						"capacity": "4",
					},
				},
			},
			"bpp/providers": []map[string]interface{}{
				{
					"id": "provider_1",
					"descriptor": map[string]interface{}{
						"name": "Open Mobility",
					},
					"locations": []map[string]interface{}{
						{
							"id":  "location_1",
							"gps": "19.0760,72.8777", // Mumbai
						},
					},
					"items": []map[string]interface{}{
						{
							"id": "item_1",
							"descriptor": map[string]interface{}{
								"name": "Standard Ride",
							},
							"price": map[string]interface{}{
								"currency": "INR",
								"value":    "250.00",
							},
						},
					},
				},
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_search"),
		Message: searchResponse,
	}
}

func (s *Service) handleSelect(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn select request",
		zap.String("transaction_id", req.Context.Transaction))

	response := s.processSelectRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processSelectRequest(req BecknMessage) BecknResponse {
	// Mock select response
	selectResponse := map[string]interface{}{
		"order": map[string]interface{}{
			"id":     "order_12345",
			"status": "QUOTE",
			"quote": map[string]interface{}{
				"price": map[string]interface{}{
					"currency": "INR",
					"value":    "250.00",
				},
				"breakup": []map[string]interface{}{
					{
						"title": "Base Fare",
						"price": map[string]interface{}{
							"currency": "INR",
							"value":    "200.00",
						},
					},
					{
						"title": "Distance Charge",
						"price": map[string]interface{}{
							"currency": "INR",
							"value":    "50.00",
						},
					},
				},
			},
			"provider": map[string]interface{}{
				"id": "provider_1",
				"descriptor": map[string]interface{}{
					"name": "Open Mobility",
				},
			},
			"items": []map[string]interface{}{
				{
					"id":             "item_1",
					"fulfillment_id": "fulfillment_1",
				},
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_select"),
		Message: selectResponse,
	}
}

func (s *Service) handleInit(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn init request",
		zap.String("transaction_id", req.Context.Transaction))

	response := s.processInitRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processInitRequest(req BecknMessage) BecknResponse {
	// Mock init response
	initResponse := map[string]interface{}{
		"order": map[string]interface{}{
			"id":     "order_12345",
			"status": "INITIATED",
			"provider": map[string]interface{}{
				"id": "provider_1",
			},
			"items": []map[string]interface{}{
				{
					"id": "item_1",
				},
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_init"),
		Message: initResponse,
	}
}

func (s *Service) handleConfirm(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn confirm request",
		zap.String("transaction_id", req.Context.Transaction))

	response := s.processConfirmRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processConfirmRequest(req BecknMessage) BecknResponse {
	// Mock confirm response
	confirmResponse := map[string]interface{}{
		"order": map[string]interface{}{
			"id":     "order_12345",
			"status": "CONFIRMED",
			"provider": map[string]interface{}{
				"id": "provider_1",
			},
			"items": []map[string]interface{}{
				{
					"id": "item_1",
				},
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_confirm"),
		Message: confirmResponse,
	}
}

func (s *Service) handleStatus(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn status request",
		zap.String("transaction_id", req.Context.Transaction))

	response := s.processStatusRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processStatusRequest(req BecknMessage) BecknResponse {
	// Mock status response
	statusResponse := map[string]interface{}{
		"order": map[string]interface{}{
			"id":     "order_12345",
			"status": "CONFIRMED",
			"provider": map[string]interface{}{
				"id": "provider_1",
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_status"),
		Message: statusResponse,
	}
}

func (s *Service) handleTrack(w http.ResponseWriter, r *http.Request) {
	var req BecknMessage
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.sendBecknError(w, req.Context, "json_parse_error", err.Error())
		return
	}

	s.logger.Info("Received Beckn track request",
		zap.String("transaction_id", req.Context.Transaction))

	response := s.processTrackRequest(req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (s *Service) processTrackRequest(req BecknMessage) BecknResponse {
	// Mock track response
	trackResponse := map[string]interface{}{
		"order": map[string]interface{}{
			"id":     "order_12345",
			"status": "CONFIRMED",
			"tracking": map[string]interface{}{
				"url":    "http://localhost:8084/track/order_12345",
				"status": "active",
			},
		},
	}

	return BecknResponse{
		Context: s.createResponseContext(req.Context, "on_track"),
		Message: trackResponse,
	}
}

func (s *Service) createResponseContext(reqContext BecknContext, action string) BecknContext {
	return BecknContext{
		Domain:      reqContext.Domain,
		Country:     reqContext.Country,
		City:        reqContext.City,
		Action:      action,
		CoreVersion: reqContext.CoreVersion,
		BppID:       "open-mobility-platform",
		BppURI:      "http://localhost:8084",
		Timestamp:   time.Now().Format(time.RFC3339),
		MessageID:   fmt.Sprintf("msg_%d", time.Now().Unix()),
		Transaction: reqContext.Transaction,
	}
}

func (s *Service) sendBecknError(w http.ResponseWriter, reqContext BecknContext, code, message string) {
	response := BecknResponse{
		Context: s.createResponseContext(reqContext, "error"),
		Error: &BecknError{
			Type:    "CORE-ERROR",
			Code:    code,
			Message: message,
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	json.NewEncoder(w).Encode(response)
}

func (s *Service) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.HealthCheck(); err != nil {
		http.Error(w, fmt.Sprintf("Health check failed: %v", err), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":     "healthy",
		"service":    "beckn-gateway",
		"public_key": hex.EncodeToString(s.pubKey),
		"timestamp":  time.Now().Unix(),
	})
}

func (s *Service) HealthCheck() error {
	// Basic health check - in a real implementation, check dependencies
	return nil
}

func (s *Service) signMessage(message []byte) []byte {
	// Sign message with Ed25519 private key
	signature := ed25519.Sign(s.privKey, message)
	return signature
}

func (s *Service) verifySignature(message, signature []byte) bool {
	// Verify signature with Ed25519 public key
	return ed25519.Verify(s.pubKey, message, signature)
}
