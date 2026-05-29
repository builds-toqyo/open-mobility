# Open Mobility Platform

A comprehensive Go + Tile38 open mobility platform supporting zero-commission ride-hailing, multi-modal transit integration, and Beckn/ONDC protocol compliance.

## Project Overview

This platform provides a complete mobility solution with:
- **Zero-commission ride-hailing** with dynamic pricing
- **Multi-modal transit integration** (auto, car, bike, public transit)
- **Beckn/ONDC protocol compliance** for interoperability
- **Real-time geospatial operations** with Tile38
- **Comprehensive safety features** and notifications
- **Open data analytics** and public APIs

## Current Implementation Status

### Complete
- **Phase 1**: Infrastructure setup (Docker Compose, PostgreSQL+TimescaleDB, Kafka, Redis, OSRM)
- **Protobuf contracts** for all services
- **CI/CD pipeline** with security scanning

### Mock Implementation (Needs Real Implementation)
- **Phase 2**: Telemetry ingestion service
- **Phase 3**: Driver matching and ride lifecycle
- **Phase 4**: Fare engine and special zone management
- **Phase 5**: Notification dispatcher and safety monitoring
- **Phase 6**: Beckn/ONDC gateway
- **Phase 7**: Multi-modal transit integration

### Not Started
- **Phase 8**: Observability, hardening & launch preparation

> **Note**: Currently, all services have mock implementations. Real business logic and external integrations need to be implemented for production use.

## Architecture

### Microservices (12 total)
- **telemetry-ingestor**: gRPC server for real-time GPS data
- **driver-offer-allocator**: Geospatial driver matching
- **ride-lifecycle**: State machine for ride management
- **fare-engine**: Dynamic pricing calculation
- **special-zone**: Geofencing and surge pricing
- **notification-dispatcher**: Multi-channel notifications
- **safety-monitor**: SOS alerts and route deviation
- **beckn-gateway**: Beckn/ONDC protocol gateway
- **analytics-aggregator**: Public analytics API
- **gtfs-ingestor**: GTFS feed processing
- **transit-planner**: Multi-modal trip planning
- **search-result-aggregator**: Unified catalog

### Technology Stack
- **Go 1.26+** with gRPC and HTTP APIs
- **Tile38** for geospatial operations
- **PostgreSQL + TimescaleDB** for time-series data
- **Kafka** for event streaming
- **Redis** for caching
- **OSRM** for routing calculations
- **Docker Compose** for local development

## Quick Start

### Prerequisites
- Go 1.26+
- Docker and Docker Compose
- Make

### Setup
```bash
# Clone the repository
git clone https://github.com/builds-toqyo/open-mobility.git
cd open-mobility

# Start infrastructure services
make docker-run

# Build all services
make build

# Run the platform
make run
```

### Makefile Commands
```bash
# Build and test everything
make all

# Build the application
make build

# Run the application
make run

# Create DB container
make docker-run

# Shutdown DB Container
make docker-down

# Database integration tests
make itest

# Live reload the application
make watch

# Run the test suite
make test

# Clean up binary from the last build
make clean
```

## Services & APIs

### Core Mobility Services
- **Telemetry Ingestion**: gRPC endpoint for real-time GPS data
- **Driver Matching**: REST API for driver allocation
- **Ride Management**: gRPC service for ride lifecycle
- **Fare Calculation**: REST API for dynamic pricing

### Integration Services
- **Beckn Gateway**: `/beckn/*` endpoints for protocol compliance
- **GTFS Ingestor**: `/gtfs/*` endpoints for transit data
- **Search Aggregator**: `/search/*` endpoints for unified catalog

### Safety & Notifications
- **Safety Monitor**: `/safety/*` endpoints for SOS alerts
- **Notification Dispatcher**: `/notifications/*` endpoints
- **Analytics**: `/analytics/*` public endpoints

## Development

### Project Structure
```
github.com/builds-toqyo/open-mobility/
├── cmd/                    # Service entry points
├── internal/services/      # Service implementations
├── pkg/                    # Shared packages
├── proto/                  # Protobuf definitions
├── db/migrations/          # Database migrations
├── docker-compose.yml      # Infrastructure
└── .github/workflows/      # CI/CD pipeline
```

### Database Migrations
```bash
# Run all migrations
make migrate-up

# Rollback migrations
make migrate-down

# Create new migration
make migrate-create name=add_new_table
```

### Testing
```bash
# Run unit tests
make test

# Run integration tests
make itest

# Run with coverage
make coverage
```

## API Documentation

### Authentication
Currently using mock authentication. Production implementation needed.

### Rate Limiting
Basic rate limiting implemented. Production-grade throttling needed.

### Monitoring
Health checks available at `/health` for all services.

## Production Requirements

### Critical Implementation Gaps
- [ ] Real Firebase Cloud Messaging integration
- [ ] Actual SMS service (Twilio) integration
- [ ] Real OSRM routing with proper error handling
- [ ] WebSocket server for real-time notifications
- [ ] Proper authentication and authorization
- [ ] Comprehensive monitoring and alerting

### External Dependencies
- **Firebase**: Push notifications
- **Twilio**: SMS notifications  
- **Payment Gateway**: Fare processing
- **Traffic APIs**: Real-time routing
- **Emergency Services**: SOS integration

## Roadmap

### Phase 1: Infrastructure
- Docker Compose setup
- Database schema
- CI/CD pipeline

### Phase 2-7: Business Logic
- Replace mock implementations with real business logic
- Add external API integrations
- Implement proper error handling

### Phase 8: Production Launch
- Security hardening
- Performance optimization
- Monitoring and alerting
- Production deployment

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

##  License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Support

For questions and support:
- Create an issue on GitHub
- Check the [TODO.md](TODO.md) for detailed implementation status
- Review the architecture documentation in `/docs/`

---

*Last Updated: 2026-05-28*  
*Status: Infrastructure Complete, Business Logic in Development*
