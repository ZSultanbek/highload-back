package resilience

import (
	"errors"
	"sync"
	"time"
)

type CBState int32

const (
	StateClosed   CBState = 0
	StateOpen     CBState = 1
	StateHalfOpen CBState = 2
)

func (s CBState) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

var ErrCircuitOpen = errors.New("circuit breaker open")

type CBConfig struct {
	Name             string
	FailureThreshold int           // consecutive failures before opening
	SuccessThreshold int           // consecutive successes in half-open before closing
	OpenTimeout      time.Duration // cooldown before transitioning open -> half-open
	HalfOpenMax      int           // max concurrent probe requests in half-open
	OnStateChange    func(CBState) // optional telemetry callback
}

// CircuitBreaker implements a standard Closed -> Open -> Half-Open breaker.
type CircuitBreaker struct {
	cfg CBConfig

	mu             sync.Mutex
	state          CBState
	failures       int
	successes      int
	halfOpenActive int
	openedAt       time.Time
}

func NewCircuitBreaker(cfg CBConfig) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.SuccessThreshold <= 0 {
		cfg.SuccessThreshold = 2
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 5 * time.Second
	}
	if cfg.HalfOpenMax <= 0 {
		cfg.HalfOpenMax = 2
	}
	return &CircuitBreaker{cfg: cfg, state: StateClosed}
}

func (cb *CircuitBreaker) State() CBState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateOpen && time.Since(cb.openedAt) >= cb.cfg.OpenTimeout {
		return StateHalfOpen
	}
	return cb.state
}

// Execute runs fn if the breaker allows it, recording success or failure.
// Note: caller should only return errors that represent dependency faults
// (not 404 NotFound or 400 InvalidArgument).
func (cb *CircuitBreaker) Execute(fn func() error) error {
	if !cb.allow() {
		return ErrCircuitOpen
	}
	err := fn()
	cb.record(err)
	return err
}

func (cb *CircuitBreaker) allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		return true
	case StateOpen:
		if time.Since(cb.openedAt) >= cb.cfg.OpenTimeout {
			cb.setStateLocked(StateHalfOpen)
			cb.successes = 0
			cb.halfOpenActive = 1
			return true
		}
		return false
	case StateHalfOpen:
		if cb.halfOpenActive < cb.cfg.HalfOpenMax {
			cb.halfOpenActive++
			return true
		}
		return false
	default:
		return false
	}
}

func (cb *CircuitBreaker) record(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		if err != nil {
			cb.failures++
			if cb.failures >= cb.cfg.FailureThreshold {
				cb.openedAt = time.Now()
				cb.failures = 0
				cb.setStateLocked(StateOpen)
			}
		} else {
			cb.failures = 0
		}
	case StateHalfOpen:
		if cb.halfOpenActive > 0 {
			cb.halfOpenActive--
		}
		if err != nil {
			cb.successes = 0
			cb.openedAt = time.Now()
			cb.setStateLocked(StateOpen)
		} else {
			cb.successes++
			if cb.successes >= cb.cfg.SuccessThreshold {
				cb.failures = 0
				cb.successes = 0
				cb.setStateLocked(StateClosed)
			}
		}
	}
}

func (cb *CircuitBreaker) setStateLocked(next CBState) {
	if cb.state == next {
		return
	}
	cb.state = next
	if cb.cfg.OnStateChange != nil {
		cb.cfg.OnStateChange(next)
	}
}
