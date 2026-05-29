# Open Mobility Platform - Implementation Roadmap

## Overview
Production-ready, zero-commission, Beckn/ONDC-compliant ride-hailing platform built with Go + Tile38.

### Architecture Decisions
- **Hybrid Store Pattern**: Tile38 for real-time geospatial data, PostgreSQL + TimescaleDB for audit trails
- **Zero-Commission Model**: Full fare amount credited to drivers (platform_fee = 0.0)
- **Microservice Architecture**: Each service independently deployable with proper separation of concerns
- **Event-Driven**: Kafka for asynchronous communication between services

---

## Phase 1: Scaffold & Infrastructure 

### 1.1 Create go.mod with all dependencies ✅
**File**: `go.mod`
**Dependencies**:
- gRPC + Protobuf: `google.golang.org/grpc v1.79.3`, `google.golang.org/protobuf v1.36.10`
- HTTP Routing: `github.com/go-chi/chi/v5 v5.3.0`
- Tile38 Client: `github.com/tidwall/tile38 v0.0.0-20260522161816-4516e3a458db`
- PostgreSQL + TimescaleDB: `github.com/jackc/pgx/v5 v5.9.2`, `github.com/golang-migrate/migrate/v4 v4.19.1`
- Kafka: `github.com/twmb/franz-go v1.21.2`
- Redis: `github.com/redis/go-redis/v9 v9.20.0`
- Auth & Crypto: `golang.org/x/crypto v0.52.0`
- Config: `github.com/spf13/viper v1.21.0`
- Observability: `go.opentelemetry.io/otel v1.44.0`, `github.com/prometheus/client_golang v1.23.2`
- Logging: `go.uber.org/zap v1.28.0`
- Testing: `github.com/stretchr/testify v1.11.1`, `github.com/testcontainers/testcontainers-go v0.42.0`

### 1.2 Create Docker Compose with all services ✅
**File**: `docker-compose.yml`
**Services**:
- PostgreSQL 16 + TimescaleDB (port 5432)
- Tile38 (port 9851)
- Kafka + Zookeeper (ports 9092, 2181)
- Redis 7 (port 6379)
- OSRM routing engine (port 5000)
- Jaeger tracing (port 16686)
- Prometheus metrics (port 9090)
- Grafana dashboards (port 3000)
- All microservices with proper health checks and dependencies

### 1.3 Define all Protobuf contracts ✅
**Files**: 
- `proto/telemetry/telemetry.proto` - GPS streaming service
- `proto/ride/ride.proto` - Ride lifecycle management
- `proto/fare/fare.proto` - Fare calculation service
- `proto/beckn/beckn.proto` - Beckn/ONDC protocol implementation

**Generated Go code**: All protobuf files compiled with `protoc-gen-go` and `protoc-gen-go-grpc`

### 1.4 Set up monorepo layout and CI pipeline ✅
**Structure**:
```
github.com/builds-toqyo/open-mobility/
├── cmd/                    # Service entry points
├── internal/               # Private application code
├── pkg/                    # Shared libraries
├── proto/                  # Protocol buffers
├── db/                     # Database migrations
├── scripts/                # Build/deployment scripts
├── deploy/                 # Kubernetes manifests
└── docker-compose.yml
```

**CI/CD**: `.github/workflows/ci.yml` with linting, testing, integration tests, and Docker builds

---

## Phase 2: Geospatial Hot Layer

### 2.1 Build telemetry-ingestor gRPC server ✅
**Files**:
- `cmd/telemetry-ingestor/main.go` - Service entry point
- `internal/services/telemetry-ingestor/service.go` - Core business logic
- `internal/services/telemetry-ingestor/grpc_server.go` - gRPC server implementation
- `pkg/tile38/client.go` - Custom Tile38 client wrapper

**Features**:
- gRPC streaming for real-time GPS data from drivers
- Tile38 SET operations for fleet management
- Kafka publishing to `location.raw` topic
- Health checks and graceful shutdown
- Integration with observability stack

**API Endpoints**:
- `StreamLocation()` - Bidirectional stream for GPS updates
- `GetDriverLocation()` - Query current driver location

---

## Phase 3: Ride Lifecycle & Matching

### 3.1 Implement driver-offer-allocator service 
**Files**:
- `cmd/driver-offer-allocator/main.go` - Service entry point
- `internal/services/driver-offer-allocator/service.go` - HTTP API + Tile38 integration

**Features**:
- HTTP API for ride allocation
- Tile38 NEARBY queries for driver discovery
- Kafka consumer for ride requests (`ride.requests` topic)
- Driver broadcasting via Kafka (`driver.notifications` topic)
- Health checks and monitoring

**API Endpoints**:
- `POST /api/v1/allocate` - Allocate drivers for ride
- `GET /api/v1/drivers/nearby` - Find nearby drivers
- `POST /api/v1/broadcast` - Broadcast ride request to drivers
- `GET /api/v1/health` - Health check

### 3.2 Implement ride-lifecycle service ⏳ PENDING
**Files to Create**:
- `cmd/ride-lifecycle/main.go` - Service entry point
- `internal/services/ride-lifecycle/service.go` - State machine implementation
- `internal/services/ride-lifecycle/state_machine.go` - Ride state transitions
- `internal/services/ride-lifecycle/database.go` - Database operations

**Features to Implement**:
- Ride state machine: Searching → Offered → Confirmed → EnRoute → InTrip → Completed → Settled
- PostgreSQL integration with pgx/v5
- Kafka event publishing for state changes
- gRPC API for ride operations
- Database migrations with golang-migrate

**Ride States**:
```go
type RideStatus string
const (
    RideStatusSearching   RideStatus = "SEARCHING"
    RideStatusOffered     RideStatus = "OFFERED"
    RideStatusConfirmed   RideStatus = "CONFIRMED"
    RideStatusEnRoute     RideStatus = "EN_ROUTE"
    RideStatusInTrip      RideStatus = "IN_TRIP"
    RideStatusCompleted   RideStatus = "COMPLETED"
    RideStatusCancelled   RideStatus = "CANCELLED"
    RideStatusSettled     RideStatus = "SETTLED"
)
```

---

## Phase 4: Fare Engine & Zone Management

### 4.1 Create fare-engine service
**Files to Create**:
- `cmd/fare-engine/main.go` - Service entry point
- `internal/services/fare-engine/service.go` - Fare calculation logic
- `internal/services/fare-engine/osrm_client.go` - OSRM routing integration
- `internal/services/fare-engine/tariff_calculator.go` - Pricing algorithms

**Features to Implement**:
- OSRM distance matrix integration
- Tariff table lookup with Redis caching
- Zone-based pricing modifiers
- Tip ingestion and processing
- Zero-commission fare ledger updates
- HTTP API for fare calculations

**API Endpoints**:
- `POST /api/v1/calculate` - Calculate fare for route
- `GET /api/v1/tariff/{city}/{vehicle_class}` - Get tariff matrix
- `PUT /api/v1/tariff` - Update tariff matrix (admin)

### 4.2 Create special-zone management
**Files to Create**:
- `cmd/special-zone/main.go` - Service entry point
- `internal/services/special-zone/service.go` - Zone management
- `internal/services/special-zone/geofence.go` - Tile38 polygon operations
- `internal/services/special-zone/pricing.go` - Zone-based pricing

**Features to Implement**:
- Tile38 polygon geofences for airports, surge areas
- Zone pricing modifiers (airport surcharge, surge pricing)
- Real-time zone updates synchronized to Tile38
- Integration with fare-engine for pricing
- Admin API for zone management

**Tile38 Operations**:
- `SET zones airport POLYGON (...)` - Define zone boundaries
- `INTERSECTS zones airport POINT lat lng` - Check if point in zone
- Webhook setup for zone entry/exit events

---

## Phase 5: Notifications & Safety

### 5.1 Build notification-dispatcher
**Files to Create**:
- `cmd/notification-dispatcher/main.go` - Service entry point
- `internal/services/notification-dispatcher/service.go` - Notification logic
- `internal/services/notification-dispatcher/fcm_client.go` - Firebase Cloud Messaging
- `internal/services/notification-dispatcher/sms_client.go` - SMS integration
- `internal/services/notification-dispatcher/websocket.go` - WebSocket push

**Features to Implement**:
- Tile38 webhook event consumption
- Kafka event processing
- FCM push notifications (real + mock)
- SMS notifications (real + mock)
- WebSocket real-time updates
- Notification templates and localization

**Event Sources**:
- Tile38 webhooks (geofence triggers)
- Kafka events (ride state changes, driver allocation)
- Service-to-service calls (SOS alerts, ETA updates)

### 5.2 Build safety-monitor
**Files to Create**:
- `cmd/safety-monitor/main.go` - Service entry point
- `internal/services/safety-monitor/service.go` - Safety monitoring logic
- `internal/services/safety-monitor/route_deviation.go` - OSRM deviation detection
- `internal/services/safety-monitor/sos_handler.go` - SOS trigger handling

**Features to Implement**:
- OSRM reference polyline comparison
- Route deviation detection (>200m threshold)
- SOS trigger processing (rider/driver initiated)
- Emergency API integration
- Ops dashboard queue management
- Real-time safety alerts

**Safety Features**:
- Route deviation monitoring
- SOS button handling
- Emergency contact notifications
- Trip sharing and tracking
- Safety analytics and reporting

---

## Phase 6: Beckn/ONDC Gateway ⏳ PENDING

### 6.1 Implement Beckn/ONDC gateway
**Files to Create**:
- `cmd/beckn-gateway/main.go` - Service entry point
- `internal/services/beckn-gateway/service.go` - Gateway implementation
- `internal/services/beckn-gateway/signing.go` - Ed25519 signing middleware
- `internal/services/beckn-gateway/bap_handler.go` - BAP endpoint handlers
- `internal/services/beckn-gateway/bpp_handler.go` - BPP endpoint handlers

**Features to Implement**:
- All 6 Beckn API endpoints (/search, /select, /init, /confirm, /status, /track)
- Ed25519 cryptographic signing
- Dual-mode operation (BAP and BPP)
- Beckn sandbox integration tests
- Network message routing
- Protocol compliance validation

**Beckn Endpoints**:
```http
POST /search  # Broadcast mobility intent across network
POST /select  # Select specific vehicle class and route
POST /init    # Pre-booking tokenization and validation
POST /confirm # Lock ride and return signed contract
POST /status  # Poll ride state updates
POST /track   # Get live driver coordinates
```

### 6.2 Create search-result-aggregator
**Files to Create**:
- `cmd/search-result-aggregator/main.go` - Service entry point
- `internal/services/search-result-aggregator/service.go` - Aggregation logic
- `internal/services/search-result-aggregator/catalog_builder.go` - Catalog construction
- `internal/services/search-result-aggregator/multi_modal.go` - Multi-modal routing

**Features to Implement**:
- Multi-modal catalog aggregation (auto, cab, metro)
- Unified search result formatting
- Provider network integration
- Real-time availability checking
- Price comparison and ranking
- Beckn protocol compliance

---

## Phase 7: Multi-Modal Transit Integration ⏳ PENDING

### 7.1 Add GTFS schedule ingestor
**Files to Create**:
- `cmd/gtfs-ingestor/main.go` - Service entry point
- `internal/services/gtfs-ingestor/service.go` - GTFS processing
- `internal/services/gtfs-ingestor/parser.go` - GTFS file parsing
- `internal/services/gtfs-ingestor/scheduler.go` - Schedule database operations

**Features to Implement**:
- GTFS feed parsing (stops, routes, trips, stop_times)
- Schedule database storage
- Real-time GTFS-RT integration
- Transit data validation
- Schedule updates and synchronization
- Performance optimization for large datasets

### 7.2 Create public-transport-search-consumer
**Files to Create**:
- `cmd/public-transport-search/main.go` - Service entry point
- `internal/services/public-transport-search/service.go` - Transit search logic
- `internal/services/public-transport-search/routing.go` - Transit routing algorithms
- `internal/services/public-transport-search/realtime.go` - Real-time data integration

**Features to Implement**:
- Transit route search and optimization
- Real-time vehicle tracking
- Multi-leg trip planning
- Transfer time calculations
- Accessibility considerations
- Fare integration across modes

### 7.3 Build multi-leg trip planner
**Files to Create**:
- `cmd/transit-planner/main.go` - Service entry point
- `internal/services/transit-planner/service.go` - Trip planning logic
- `internal/services/transit-planner/multi_modal.go` - Multi-modal routing
- `internal/services/transit-planner/optimizer.go` - Route optimization

**Features to Implement**:
- Auto → Metro → Cab trip chaining
- Unified Beckn catalog entries
- Seamless mode transitions
- Time-based optimization
- Cost-based routing
- User preference handling

### 7.4 Create mock-transit-provider
**Files to Create**:
- `cmd/mock-transit-provider/main.go` - Service entry point
- `internal/services/mock-transit-provider/service.go` - Mock provider logic
- `internal/services/mock-transit-provider/gtfs_generator.go` - Mock GTFS generation
- `internal/services/mock-transit-provider/api.go` - Mock API endpoints

**Features to Implement**:
- Mock transit provider for staging
- Realistic GTFS data generation
- Mock vehicle tracking simulation
- Test scenario support
- Performance testing capabilities
- Development environment setup

---

## Phase 8: Observability, Hardening & Launch ⏳ PENDING

### 8.1 Add OpenTelemetry traces
**Files to Create**:
- `pkg/tracing/tracer.go` - Tracing utilities
- `pkg/tracing/middleware.go` - HTTP/gRPC tracing middleware
- `pkg/tracing/kafka.go` - Kafka tracing instrumentation
- Monitoring configuration files

**Features to Implement**:
- Distributed tracing across all services
- Custom span creation for business logic
- Trace context propagation
- Jaeger integration
- Performance monitoring
- Error tracking and alerting

### 8.2 Implement Prometheus metrics
**Files to Create**:
- `pkg/metrics/metrics.go` - Metrics collection
- `pkg/middleware/metrics.go` - HTTP metrics middleware
- `pkg/middleware/grpc_metrics.go` - gRPC metrics middleware
- Grafana dashboard configurations

**Features to Implement**:
- Business metrics (ride counts, wait times, driver income)
- Infrastructure metrics (CPU, memory, disk, network)
- Application metrics (request rates, error rates, latency)
- Custom metrics for domain-specific KPIs
- Alerting rules and notifications
- Performance baselines and SLA monitoring

### 8.3 Create Kubernetes manifests
**Files to Create**:
- `deploy/k8s/namespace.yaml` - Namespace configuration
- `deploy/k8s/configmaps/` - Configuration management
- `deploy/k8s/secrets/` - Secret management
- `deploy/k8s/deployments/` - Service deployments
- `deploy/k8s/services/` - Service definitions
- `deploy/k8s/ingress/` - Ingress configuration
- `deploy/k8s/hpa/` - Horizontal Pod Autoscalers
- `deploy/k8s/pdb/` - Pod Disruption Budgets

**Features to Implement**:
- Production-ready Kubernetes deployments
- Auto-scaling policies (HPA, VPA)
- High availability configuration
- Rolling update strategies
- Resource limits and requests
- Network policies and security
- Backup and disaster recovery

### 8.4 Load testing with k6
**Files to Create**:
- `tests/load/telemetry_load_test.js` - Telemetry service load test
- `tests/load/ride_lifecycle_test.js` - Ride lifecycle load test
- `tests/load/api_performance_test.js` - API performance test
- `tests/load/scenarios/` - Test scenario definitions

**Features to Implement**:
- Performance testing scenarios
- Load testing for all services
- Stress testing and capacity planning
- Performance regression testing
- CI/CD integration for automated testing
- Performance benchmarking and reporting

### 8.5 Build analytics-aggregator
**Files to Create**:
- `cmd/analytics-aggregator/main.go` - Service entry point
- `internal/services/analytics-aggregator/service.go` - Analytics processing
- `internal/services/analytics-aggregator/metrics.go` - Metrics calculation
- `internal/services/analytics-aggregator/api.go` - Public API endpoints

**Features to Implement**:
- Public open-data JSON endpoints
- Average wait time calculations
- Active driver counts on grid
- Average driver income metrics
- Vehicle utilization analytics
- Real-time dashboard data
- Historical trend analysis

**Public API Endpoints**:
- `GET /api/v1/analytics/wait-times` - Average wait times by area/time
- `GET /api/v1/analytics/drivers` - Active driver counts and locations
- `GET /api/v1/analytics/income` - Driver income statistics
- `GET /api/v1/analytics/utilization` - Vehicle utilization rates

---

## Database Schema

### Core Tables
- **rides** - Canonical ride records with lifecycle events
- **gps_trails** (hypertable) - TimescaleDB compressed GPS coordinates
- **fare_ledger** - Zero-commission payment records
- **drivers** - Driver profiles, verification, and stats
- **riders** - Rider profiles and preferences
- **zones** - Special zone polygon definitions
- **tariff_matrix** - Per-city, per-vehicle-type rate tables

### Migration Files
- `001_create_rides_table.up.sql` ✅
- `002_create_gps_trails_hypertable.up.sql` ✅
- `003_create_drivers_table.up.sql` ✅
- `004_create_riders_table.up.sql` ✅
- `005_create_fare_ledger_table.up.sql` ✅

---

## API Documentation

### Service Ports
- telemetry-ingestor: 50051 (gRPC)
- driver-offer-allocator: 8081 (HTTP)
- ride-lifecycle: 8082 (HTTP)
- fare-engine: 8083 (HTTP)
- beckn-gateway: 8084 (HTTP)
- notification-dispatcher: 8085 (HTTP)
- safety-monitor: 8086 (HTTP)
- analytics-aggregator: 8087 (HTTP)

### Authentication & Security
- Ed25519 cryptographic signing for Beckn protocol
- JWT-based authentication for internal APIs
- TLS encryption for all service communication
- API rate limiting and throttling
- Input validation and sanitization

---

## Development Workflow

### Local Development
```bash
# Start all services
docker-compose up -d

# Run specific service
go run cmd/telemetry-ingestor/main.go

# Run tests
go test ./...

# Generate protobuf code
protoc --go_out=. --go-grpc_out=. proto/**/*.proto

# Database migrations
migrate -path db/migrations -database "postgres://..." up
```

### Testing Strategy
- Unit tests with `go test`
- Integration tests with testcontainers-go
- End-to-end tests with Docker Compose
- Load tests with k6
- Contract tests for API compatibility

---

## Production Deployment

### Environment Configuration
- Development: `config/development.yaml`
- Staging: `config/staging.yaml`
- Production: `config/production.yaml`

### Monitoring Stack
- **Jaeger**: Distributed tracing (http://localhost:16686)
- **Prometheus**: Metrics collection (http://localhost:9090)
- **Grafana**: Dashboards and alerts (http://localhost:3000)
- **Kibana**: Log aggregation (if needed)

### Scaling Considerations
- Horizontal pod autoscaling based on CPU/memory
- Kafka partition scaling for throughput
- Tile38 clustering for high availability
- Database read replicas for query performance
- CDN for static assets and API responses

---

## Security & Compliance

### Data Protection
- GDPR compliance for user data
- Data encryption at rest and in transit
- Privacy by design principles
- Data retention policies

### Beckn/ONDC Compliance
- Protocol version compatibility
- Signature verification
- Message format validation
- Network participant verification

### Payment Security
- Zero-commission model validation
- UPI integration security
- Fraud detection mechanisms
- Audit trail maintenance

---

## Next Steps

1. **Complete Phase 3**: Finish ride-lifecycle service implementation
2. **Start Phase 4**: Implement fare-engine and special-zone management
3. **Set up CI/CD**: Configure automated testing and deployment
4. **Performance Testing**: Validate system under load
5. **Security Audit**: Conduct security assessment
6. **Production Launch**: Deploy to production environment

---

## Team Collaboration

### Code Standards
- Go fmt and go vet compliance
- golangci-lint configuration
- Code review process
- Documentation requirements

### Communication
- Daily standups for progress tracking
- Weekly architecture reviews
- Monthly planning sessions
- Incident response procedures

---

## Implementation Status

### Phase 1: Infrastructure Setup ✅ COMPLETE
- **go.mod**: Complete with all dependencies
- **Docker Compose**: Complete with Tile38, PostgreSQL+TimescaleDB, Kafka, Redis, OSRM
- **Protobuf Contracts**: Complete with all service definitions
- **Monorepo Layout**: Complete with CI/CD pipeline

### Phase 2: Telemetry Ingestion 🔄 MOCK IMPLEMENTATION
- **telemetry-ingestor**: Basic gRPC server with Tile38 integration
- **Issues**: Simplified JSON marshaling, mock location storage
- **Needs**: Real geospatial operations, proper error handling

### Phase 3: Ride Matching & Lifecycle 🔄 MOCK IMPLEMENTATION  
- **driver-offer-allocator**: Basic HTTP API with Tile38 queries
- **ride-lifecycle**: State machine with database operations
- **Issues**: Mock driver discovery, simplified allocation logic
- **Needs**: Real matching algorithms, driver availability tracking

### Phase 4: Fare & Zone Management 🔄 MOCK IMPLEMENTATION
- **fare-engine**: Basic fare calculation with OSRM integration
- **special-zone**: Zone management with Tile38 integration
- **Issues**: Mock surcharge calculation, simplified zone logic
- **Needs**: Dynamic pricing, real-time zone enforcement

### Phase 5: Notifications & Safety 🔄 MOCK IMPLEMENTATION
- **notification-dispatcher**: Multi-channel notification system
- **safety-monitor**: SOS alerts and route deviation detection
- **Issues**: Mock FCM/SMS/WebSocket implementations
- **Needs**: Real Firebase integration, actual SMS service, WebSocket server

### Phase 6: Beckn/ONDC Gateway 🔄 MOCK IMPLEMENTATION
- **beckn-gateway**: Basic Beckn protocol implementation
- **Issues**: Mock responses, simplified protocol handling
- **Needs**: Real Beckn compliance, actual BPP integrations

### Phase 7: Multi-Modal Transit 🔄 MOCK IMPLEMENTATION
- **gtfs-ingestor**: GTFS feed processing with database storage
- **transit-planner**: Multi-modal trip planning API
- **mock-transit-provider**: Mock transit provider for staging
- **search-result-aggregator**: Unified catalog across providers
- **Issues**: Mock GTFS data, simplified routing algorithms
- **Needs**: Real transit data, actual routing engines

### Phase 8: Observability & Launch ⏳ NOT STARTED
- **Analytics**: Basic metrics collection
- **Monitoring**: Health checks and logging
- **Security**: Authentication and authorization
- **Performance**: Caching and optimization
- **Deployment**: Production configuration

---

## Critical Implementation Gaps

### Real Database Operations Needed
- [ ] Proper database migrations and schema management
- [ ] Connection pooling and query optimization
- [ ] Data consistency and transaction handling
- [ ] Backup and recovery procedures

### External API Integrations Needed
- [ ] Real OSRM routing engine integration
- [ ] Firebase Cloud Messaging for push notifications
- [ ] SMS service provider (Twilio/MessageBird)
- [ ] Payment gateway integration
- [ ] Real-time traffic data providers
- [ ] Weather API integration
- [ ] Emergency services integration

### Business Logic Implementation Needed
- [ ] Real driver matching algorithms
- [ ] Dynamic pricing models
- [ ] Route optimization algorithms
- [ ] Real-time availability tracking
- [ ] Proper fare calculation with surge pricing
- [ ] Actual safety monitoring and alert systems

### Infrastructure & DevOps Needed
- [ ] Production-ready Docker configurations
- [ ] Kubernetes deployment manifests
- [ ] Monitoring and alerting systems
- [ ] Log aggregation and analysis
- [ ] Security scanning and compliance
- [ ] Performance testing and optimization

---

*Last Updated: 2026-05-28*
*Status: Phase 1 Complete, Phases 2-7 Mock Implementation Only*
