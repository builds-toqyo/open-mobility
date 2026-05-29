package ride_lifecycle

import (
	"context"
	"fmt"
	"time"

	"github.com/builds-toqyo/open-mobility/proto/ride"
	"go.uber.org/zap"
)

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

type StateTransition struct {
	From      RideStatus
	To        RideStatus
	Timestamp time.Time
	Event     string
	Metadata  map[string]interface{}
}

type RideStateMachine struct {
	rideID      string
	currentState RideStatus
	history     []StateTransition
	logger      *zap.Logger
}

func NewRideStateMachine(rideID string, logger *zap.Logger) *RideStateMachine {
	return &RideStateMachine{
		rideID:      rideID,
		currentState: RideStatusSearching,
		history:     []StateTransition{},
		logger:      logger,
	}
}

func (sm *RideStateMachine) GetCurrentState() RideStatus {
	return sm.currentState
}

func (sm *RideStateMachine) GetHistory() []StateTransition {
	return sm.history
}

func (sm *RideStateMachine) CanTransition(to RideStatus) bool {
	validTransitions := map[RideStatus][]RideStatus{
		RideStatusSearching: {RideStatusOffered, RideStatusCancelled},
		RideStatusOffered:   {RideStatusConfirmed, RideStatusCancelled},
		RideStatusConfirmed: {RideStatusEnRoute, RideStatusCancelled},
		RideStatusEnRoute:   {RideStatusInTrip, RideStatusCancelled},
		RideStatusInTrip:    {RideStatusCompleted, RideStatusCancelled},
		RideStatusCompleted: {RideStatusSettled},
		RideStatusCancelled: {RideStatusSettled},
		RideStatusSettled:   {}, // Terminal state
	}

	allowedStates, exists := validTransitions[sm.currentState]
	if !exists {
		return false
	}

	for _, allowed := range allowedStates {
		if allowed == to {
			return true
		}
	}

	return false
}

func (sm *RideStateMachine) Transition(ctx context.Context, to RideStatus, event string, metadata map[string]interface{}) error {
	if !sm.CanTransition(to) {
		return fmt.Errorf("invalid transition from %s to %s", sm.currentState, to)
	}

	transition := StateTransition{
		From:      sm.currentState,
		To:        to,
		Timestamp: time.Now(),
		Event:     event,
		Metadata:  metadata,
	}

	sm.history = append(sm.history, transition)
	sm.currentState = to

	sm.logger.Info("Ride state transition",
		zap.String("ride_id", sm.rideID),
		zap.String("from", string(transition.From)),
		zap.String("to", string(transition.To)),
		zap.String("event", event))

	// Emit state change event to Kafka
	if err := sm.emitStateChangeEvent(ctx, transition); err != nil {
		sm.logger.Error("Failed to emit state change event",
			zap.String("ride_id", sm.rideID),
			zap.Error(err))
		// Don't fail the transition, just log the error
	}

	return nil
}

func (sm *RideStateMachine) emitStateChangeEvent(ctx context.Context, transition StateTransition) error {
	// In a real implementation, this would publish to Kafka
	// For now, we'll just log the event
	sm.logger.Debug("State change event",
		zap.String("ride_id", sm.rideID),
		zap.String("event_type", "ride_state_changed"),
		zap.Any("transition", transition))

	return nil
}

func (sm *RideStateMachine) IsTerminal() bool {
	return sm.currentState == RideStatusSettled
}

func (sm *RideStateMachine) IsActive() bool {
	return sm.currentState != RideStatusCancelled && sm.currentState != RideStatusSettled
}

func (sm *RideStateMachine) GetDurationInState() time.Duration {
	if len(sm.history) == 0 {
		return time.Since(time.Now()) // Should never happen
	}

	lastTransition := sm.history[len(sm.history)-1]
	return time.Since(lastTransition.Timestamp)
}

// Convert protobuf status to internal status
func ProtoToRideStatus(status ride.RideStatus) RideStatus {
	switch status {
	case ride.RideStatus_RIDE_STATUS_SEARCHING:
		return RideStatusSearching
	case ride.RideStatus_RIDE_STATUS_OFFERED:
		return RideStatusOffered
	case ride.RideStatus_RIDE_STATUS_CONFIRMED:
		return RideStatusConfirmed
	case ride.RideStatus_RIDE_STATUS_EN_ROUTE:
		return RideStatusEnRoute
	case ride.RideStatus_RIDE_STATUS_IN_TRIP:
		return RideStatusInTrip
	case ride.RideStatus_RIDE_STATUS_COMPLETED:
		return RideStatusCompleted
	case ride.RideStatus_RIDE_STATUS_CANCELLED:
		return RideStatusCancelled
	case ride.RideStatus_RIDE_STATUS_SETTLED:
		return RideStatusSettled
	default:
		return RideStatusSearching
	}
}

// Convert internal status to protobuf
func RideStatusToProto(status RideStatus) ride.RideStatus {
	switch status {
	case RideStatusSearching:
		return ride.RideStatus_RIDE_STATUS_SEARCHING
	case RideStatusOffered:
		return ride.RideStatus_RIDE_STATUS_OFFERED
	case RideStatusConfirmed:
		return ride.RideStatus_RIDE_STATUS_CONFIRMED
	case RideStatusEnRoute:
		return ride.RideStatus_RIDE_STATUS_EN_ROUTE
	case RideStatusInTrip:
		return ride.RideStatus_RIDE_STATUS_IN_TRIP
	case RideStatusCompleted:
		return ride.RideStatus_RIDE_STATUS_COMPLETED
	case RideStatusCancelled:
		return ride.RideStatus_RIDE_STATUS_CANCELLED
	case RideStatusSettled:
		return ride.RideStatus_RIDE_STATUS_SETTLED
	default:
		return ride.RideStatus_RIDE_STATUS_UNKNOWN
	}
}
