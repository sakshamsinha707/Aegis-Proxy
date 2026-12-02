package breaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// State represents the current phase of a CircuitBreaker.
type State int32

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

// String returns a human-readable circuit state label.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrCircuitOpen is returned when a circuit breaker fast-fails a request.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// Options configures a CircuitBreaker instance.
type Options struct {
	Name                string
	FailureThreshold    int
	SuccessThreshold    int
	OpenTimeout         time.Duration
	HalfOpenMaxRequests int
	OnStateChange       func(name string, from, to State)
	Now                 func() time.Time
}

// Ticket binds an admitted request to the breaker generation active at admission
// time, preventing stale slow responses from corrupting newer generations.
type Ticket struct {
	generation uint64
	halfOpen   bool
}

// CircuitBreaker implements a thread-safe Closed -> Open -> Half-Open state machine.
type CircuitBreaker struct {
	opts  Options
	state atomic.Int32

	mu                   sync.RWMutex
	generation           uint64
	openedAt             time.Time
	consecutiveFailures  int
	consecutiveSuccesses int
	halfOpenInFlight     int
}

// New constructs a CircuitBreaker initialized in the Closed state.
func New(opts Options) *CircuitBreaker {
	if opts.FailureThreshold <= 0 {
		opts.FailureThreshold = 5
	}
	if opts.SuccessThreshold <= 0 {
		opts.SuccessThreshold = 2
	}
	if opts.OpenTimeout <= 0 {
		opts.OpenTimeout = 15 * time.Second
	}
	if opts.HalfOpenMaxRequests <= 0 {
		opts.HalfOpenMaxRequests = 1
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	cb := &CircuitBreaker{
		opts:       opts,
		generation: 1,
	}
	cb.state.Store(int32(StateClosed))
	return cb
}

// State returns the current circuit state without blocking transitions.
func (b *CircuitBreaker) State() State {
	return State(b.state.Load())
}

// CanAttempt reports whether a request is likely to be admitted right now.
// Load balancers use this as a fast filter before calling Allow.
func (b *CircuitBreaker) CanAttempt() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()

	switch State(b.state.Load()) {
	case StateClosed:
		return true
	case StateOpen:
		return b.opts.Now().Sub(b.openedAt) >= b.opts.OpenTimeout
	case StateHalfOpen:
		return b.halfOpenInFlight < b.opts.HalfOpenMaxRequests
	default:
		return false
	}
}

// Allow checks whether an incoming request may proceed and returns a Ticket
// that must be settled via RecordSuccess, RecordFailure, or Cancel.
func (b *CircuitBreaker) Allow() (Ticket, error) {
	var transition *[2]State

	b.mu.Lock()
	cur := State(b.state.Load())
	switch cur {
	case StateClosed:
		ticket := Ticket{generation: b.generation}
		b.mu.Unlock()
		return ticket, nil

	case StateOpen:
		if b.opts.Now().Sub(b.openedAt) < b.opts.OpenTimeout {
			b.mu.Unlock()
			return Ticket{}, ErrCircuitOpen
		}
		// Cooldown elapsed: transition Open -> HalfOpen and admit this caller as the probe.
		b.transitionLocked(StateHalfOpen)
		transition = &[2]State{StateOpen, StateHalfOpen}
		b.halfOpenInFlight = 1
		ticket := Ticket{generation: b.generation, halfOpen: true}
		b.mu.Unlock()
		b.notify(transition)
		return ticket, nil

	case StateHalfOpen:
		if b.halfOpenInFlight >= b.opts.HalfOpenMaxRequests {
			b.mu.Unlock()
			return Ticket{}, ErrCircuitOpen
		}
		b.halfOpenInFlight++
		ticket := Ticket{generation: b.generation, halfOpen: true}
		b.mu.Unlock()
		return ticket, nil

	default:
		b.mu.Unlock()
		return Ticket{}, ErrCircuitOpen
	}
}

// RecordSuccess settles an admitted request as healthy.
func (b *CircuitBreaker) RecordSuccess(t Ticket) {
	var transition *[2]State

	b.mu.Lock()
	if t.generation != b.generation {
		b.mu.Unlock()
		return
	}

	cur := State(b.state.Load())
	switch cur {
	case StateClosed:
		b.consecutiveFailures = 0
	case StateHalfOpen:
		if t.halfOpen && b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
		b.consecutiveSuccesses++
		if b.consecutiveSuccesses >= b.opts.SuccessThreshold {
			b.transitionLocked(StateClosed)
			transition = &[2]State{StateHalfOpen, StateClosed}
		}
	}
	b.mu.Unlock()

	b.notify(transition)
}

// RecordFailure settles an admitted request as an upstream failure.
func (b *CircuitBreaker) RecordFailure(t Ticket) {
	var transition *[2]State

	b.mu.Lock()
	if t.generation != b.generation {
		b.mu.Unlock()
		return
	}

	cur := State(b.state.Load())
	switch cur {
	case StateClosed:
		b.consecutiveFailures++
		if b.consecutiveFailures >= b.opts.FailureThreshold {
			b.openedAt = b.opts.Now()
			b.transitionLocked(StateOpen)
			transition = &[2]State{StateClosed, StateOpen}
		}
	case StateHalfOpen:
		if t.halfOpen && b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
		b.openedAt = b.opts.Now()
		b.transitionLocked(StateOpen)
		transition = &[2]State{StateHalfOpen, StateOpen}
	}
	b.mu.Unlock()

	b.notify(transition)
}

// Cancel releases any Half-Open probe slot when a request is aborted by the
// downstream client (e.g. context.Canceled) without blaming the upstream.
func (b *CircuitBreaker) Cancel(t Ticket) {
	b.mu.Lock()
	if t.generation == b.generation && t.halfOpen && State(b.state.Load()) == StateHalfOpen {
		if b.halfOpenInFlight > 0 {
			b.halfOpenInFlight--
		}
	}
	b.mu.Unlock()
}

func (b *CircuitBreaker) transitionLocked(next State) {
	b.state.Store(int32(next))
	b.generation++
	b.consecutiveFailures = 0
	b.consecutiveSuccesses = 0
	b.halfOpenInFlight = 0
}

func (b *CircuitBreaker) notify(transition *[2]State) {
	if transition != nil && b.opts.OnStateChange != nil {
		b.opts.OnStateChange(b.opts.Name, transition[0], transition[1])
	}
}
