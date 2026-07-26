package adaptive

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

const ewmaAlpha = 0.25

type Tuning struct {
	IncreaseAfter int
	DecreaseRatio float64
}

func DefaultTuning() Tuning {
	return Tuning{
		IncreaseAfter: 2,
		DecreaseRatio: 0.5,
	}
}

func NormalizeTuning(tuning Tuning) (Tuning, error) {
	return tuning.normalized()
}

func (tuning Tuning) normalized() (Tuning, error) {
	defaults := DefaultTuning()
	if tuning.IncreaseAfter == 0 {
		tuning.IncreaseAfter = defaults.IncreaseAfter
	}
	if tuning.DecreaseRatio == 0 {
		tuning.DecreaseRatio = defaults.DecreaseRatio
	}
	if tuning.IncreaseAfter < 1 {
		return Tuning{}, errors.New("adaptive increase threshold must be positive")
	}
	if tuning.DecreaseRatio <= 0 || tuning.DecreaseRatio >= 1 {
		return Tuning{}, errors.New("adaptive decrease ratio must be between zero and one")
	}
	return tuning, nil
}

type Config struct {
	TransferID string
	Min        int
	Initial    int
	Max        int
	Tuning     Tuning
	Observer   func(Snapshot)
	Now        func() time.Time
}

type Snapshot struct {
	TransferID          string        `json:"transfer_id"`
	Current             int           `json:"current"`
	Min                 int           `json:"min"`
	Max                 int           `json:"max"`
	SuccessfulTasks     int64         `json:"successful_tasks"`
	FailedAttempts      int64         `json:"failed_attempts"`
	TransferredBytes    int64         `json:"transferred_bytes"`
	EWMALatency         time.Duration `json:"ewma_latency"`
	EWMABytesPerSecond  float64       `json:"ewma_bytes_per_second"`
	LastAdjustment      string        `json:"last_adjustment,omitempty"`
	LastAdjustmentAt    time.Time     `json:"last_adjustment_at,omitempty"`
	SuccessesSinceShift int           `json:"successes_since_shift"`
}

func (snapshot Snapshot) Validate() error {
	if strings.TrimSpace(snapshot.TransferID) != snapshot.TransferID {
		return errors.New("adaptive transfer ID cannot contain surrounding whitespace")
	}
	if snapshot.Min < 1 || snapshot.Current < snapshot.Min || snapshot.Max < snapshot.Current {
		return errors.New("adaptive concurrency snapshot is outside its bounds")
	}
	if snapshot.SuccessfulTasks < 0 ||
		snapshot.FailedAttempts < 0 ||
		snapshot.TransferredBytes < 0 ||
		snapshot.SuccessesSinceShift < 0 {
		return errors.New("adaptive counters cannot be negative")
	}
	if snapshot.EWMALatency < 0 ||
		math.IsNaN(snapshot.EWMABytesPerSecond) ||
		math.IsInf(snapshot.EWMABytesPerSecond, 0) ||
		snapshot.EWMABytesPerSecond < 0 {
		return errors.New("adaptive measurements must be finite and non-negative")
	}
	switch snapshot.LastAdjustment {
	case "", "additive_increase", "multiplicative_decrease":
	default:
		return fmt.Errorf("unsupported adaptive adjustment %q", snapshot.LastAdjustment)
	}
	if snapshot.LastAdjustment == "" && !snapshot.LastAdjustmentAt.IsZero() {
		return errors.New("adaptive adjustment time requires an adjustment")
	}
	return nil
}

type Controller struct {
	mu sync.Mutex

	id       string
	current  int
	min      int
	max      int
	tuning   Tuning
	observer func(Snapshot)
	now      func() time.Time

	successfulTasks     int64
	failedAttempts      int64
	transferredBytes    int64
	ewmaLatency         float64
	ewmaBytesPerSecond  float64
	lastAdjustment      string
	lastAdjustmentAt    time.Time
	successesSinceShift int
}

func New(config Config) (*Controller, error) {
	if strings.TrimSpace(config.TransferID) != config.TransferID {
		return nil, errors.New("adaptive transfer ID cannot contain surrounding whitespace")
	}
	if config.Min < 1 || config.Initial < 1 || config.Max < 1 {
		return nil, errors.New("adaptive concurrency values must be positive")
	}
	if config.Min > config.Max || config.Initial < config.Min || config.Initial > config.Max {
		return nil, errors.New("adaptive initial concurrency must be within min/max bounds")
	}
	tuning, err := config.Tuning.normalized()
	if err != nil {
		return nil, err
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	return &Controller{
		id:       config.TransferID,
		current:  config.Initial,
		min:      config.Min,
		max:      config.Max,
		tuning:   tuning,
		observer: config.Observer,
		now:      config.Now,
	}, nil
}

func (c *Controller) Current() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

func (c *Controller) ObserveSuccess(sizeBytes int64, duration time.Duration) Snapshot {
	if sizeBytes < 0 {
		sizeBytes = 0
	}
	if duration <= 0 {
		duration = time.Nanosecond
	}
	c.mu.Lock()
	c.successfulTasks++
	c.transferredBytes += sizeBytes
	c.successesSinceShift++
	c.ewmaLatency = updateEWMA(c.ewmaLatency, float64(duration))
	rate := float64(sizeBytes) / duration.Seconds()
	c.ewmaBytesPerSecond = updateEWMA(c.ewmaBytesPerSecond, rate)
	if c.current < c.max && c.successesSinceShift >= c.tuning.IncreaseAfter {
		c.current++
		c.successesSinceShift = 0
		c.lastAdjustment = "additive_increase"
		c.lastAdjustmentAt = c.now().UTC()
	}
	snapshot := c.snapshotLocked()
	observer := c.observer
	c.mu.Unlock()
	notify(observer, snapshot)
	return snapshot
}

func (c *Controller) ObserveFailure(retryable bool) Snapshot {
	c.mu.Lock()
	c.failedAttempts++
	c.successesSinceShift = 0
	if retryable && c.current > c.min {
		next := int(math.Floor(float64(c.current) * c.tuning.DecreaseRatio))
		if next < c.min {
			next = c.min
		}
		if next == c.current {
			next = c.current - 1
		}
		c.current = next
		c.lastAdjustment = "multiplicative_decrease"
		c.lastAdjustmentAt = c.now().UTC()
	}
	snapshot := c.snapshotLocked()
	observer := c.observer
	c.mu.Unlock()
	notify(observer, snapshot)
	return snapshot
}

func (c *Controller) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshotLocked()
}

func (c *Controller) snapshotLocked() Snapshot {
	return Snapshot{
		TransferID:          c.id,
		Current:             c.current,
		Min:                 c.min,
		Max:                 c.max,
		SuccessfulTasks:     c.successfulTasks,
		FailedAttempts:      c.failedAttempts,
		TransferredBytes:    c.transferredBytes,
		EWMALatency:         time.Duration(c.ewmaLatency),
		EWMABytesPerSecond:  c.ewmaBytesPerSecond,
		LastAdjustment:      c.lastAdjustment,
		LastAdjustmentAt:    c.lastAdjustmentAt,
		SuccessesSinceShift: c.successesSinceShift,
	}
}

func updateEWMA(previous float64, sample float64) float64 {
	if previous == 0 {
		return sample
	}
	return ewmaAlpha*sample + (1-ewmaAlpha)*previous
}

func notify(observer func(Snapshot), snapshot Snapshot) {
	if observer != nil {
		observer(snapshot)
	}
}

func (snapshot Snapshot) String() string {
	return fmt.Sprintf(
		"concurrency=%d bounds=%d..%d success=%d failures=%d throughput=%.0fB/s",
		snapshot.Current,
		snapshot.Min,
		snapshot.Max,
		snapshot.SuccessfulTasks,
		snapshot.FailedAttempts,
		snapshot.EWMABytesPerSecond,
	)
}
