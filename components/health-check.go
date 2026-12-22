package components

import (
	"time"
)

const maxHealthCheckRetryBudget = 10 * time.Second

// HealthCheckPolicy schedules one sequence of health check attempts within the time reserved before a host's deadline
// The policy is stateful and must not be shared by concurrent retry sequences
type HealthCheckPolicy struct {
	deadline time.Duration
	attempts int
}

// NewHealthCheckPolicy builds a fresh retry sequence for a health check deadline
func NewHealthCheckPolicy(deadline time.Duration) *HealthCheckPolicy {
	return &HealthCheckPolicy{deadline: deadline}
}

// Deadline returns the maximum allowed gap between successful health checks
func (p *HealthCheckPolicy) Deadline() time.Duration {
	return p.deadline
}

// Interval returns the delay before a new sequence of health check attempts begins
func (p *HealthCheckPolicy) Interval() time.Duration {
	return p.deadline - p.Budget()
}

// Budget returns how long one sequence may keep retrying, which is half the deadline capped at ten seconds
// Callers must end the sequence once it is spent, because the registration may expire right after
func (p *HealthCheckPolicy) Budget() time.Duration {
	return min(max(p.deadline/2, time.Duration(0)), maxHealthCheckRetryBudget)
}

// AttemptTimeout returns one quarter of the retry budget, so three attempts fit in it even if every one of them times out
func (p *HealthCheckPolicy) AttemptTimeout() time.Duration {
	return p.Budget() / 4
}

// Attempts returns how many failed attempts have been observed by NextRetryDelay in the current sequence
func (p *HealthCheckPolicy) Attempts() int {
	return p.attempts
}

// NextRetryDelay records a failed attempt and returns the delay before the next one, which doubles once and then stays the same
// The first two delays use the quarter of the budget that three timed out attempts leave
// It never stops the sequence, because attempts that fail right away leave most of the budget to outlast a short outage
func (p *HealthCheckPolicy) NextRetryDelay() time.Duration {
	p.attempts++
	return (p.Budget() / 12) << min(p.attempts-1, 1)
}

// NextBackOff lets the policy be consumed directly by retry loops that use the backoff.BackOff contract
func (p *HealthCheckPolicy) NextBackOff() time.Duration {
	return p.NextRetryDelay()
}

// Reset starts a new sequence with no attempts recorded
func (p *HealthCheckPolicy) Reset() {
	p.attempts = 0
}
