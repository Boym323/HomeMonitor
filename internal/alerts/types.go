// Package alerts evaluates threshold rules and records deduplicated incidents.
package alerts

import (
	"errors"
	"math"
	"regexp"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type DeviceState string

const (
	Unknown     DeviceState = "unknown"
	Available   DeviceState = "available"
	Degraded    DeviceState = "degraded"
	Unavailable DeviceState = "unavailable"
)

type CollectorState string

const (
	CollectorOK     CollectorState = "ok"
	CollectorFailed CollectorState = "failed"
)

type Severity string

const (
	Warning  Severity = "warning"
	Critical Severity = "critical"
)

type Direction string

const (
	Above Direction = "above"
	Below Direction = "below"
)

type ServiceWindow struct {
	Weekdays    []time.Weekday `json:"weekdays" yaml:"weekdays"`
	StartMinute int            `json:"start_minute" yaml:"start_minute"`
	EndMinute   int            `json:"end_minute" yaml:"end_minute"`
	TimeZone    string         `json:"timezone" yaml:"timezone"`
}
type Rule struct {
	ID                  string          `json:"id" yaml:"id"`
	Metric              string          `json:"metric" yaml:"metric"`
	Unit                string          `json:"unit" yaml:"unit"`
	Direction           Direction       `json:"direction" yaml:"direction"`
	Threshold           float64         `json:"threshold" yaml:"threshold"`
	Hysteresis          float64         `json:"hysteresis" yaml:"hysteresis"`
	Severity            Severity        `json:"severity" yaml:"severity"`
	Consecutive         int             `json:"consecutive" yaml:"consecutive"`
	RecoveryConsecutive int             `json:"recovery_consecutive" yaml:"recovery_consecutive"`
	Windows             []ServiceWindow `json:"windows,omitempty" yaml:"windows,omitempty"`
}
type Incident struct {
	ID         string     `json:"id"`
	RuleID     string     `json:"rule_id"`
	Collector  string     `json:"collector,omitempty"`
	Device     string     `json:"device"`
	Metric     string     `json:"metric"`
	Unit       string     `json:"unit"`
	Severity   Severity   `json:"severity"`
	State      string     `json:"state"`
	StartedAt  time.Time  `json:"started_at"`
	ResolvedAt *time.Time `json:"resolved_at,omitempty"`
	Value      float64    `json:"value"`
}
type Event struct {
	Action   string    `json:"action"`
	At       time.Time `json:"at"`
	Incident Incident  `json:"incident"`
}
type Evaluation struct {
	Device    DeviceState    `json:"device_state"`
	Collector CollectorState `json:"collector_state"`
	Incident  *Incident      `json:"incident,omitempty"`
}
type Journal interface {
	Read() ([]Event, error)
	Append(Event) error
}

// NotificationSink receives new incident transition events synchronously. It is an
// in-process test seam; application startup does not configure external sinks.
type NotificationSink interface {
	Notify(Event)
}

var ruleIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
var ruleMetricPattern = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]{0,127}$`)
var ruleUnitPattern = regexp.MustCompile(`^[a-zA-Z0-9._/%-]{1,32}$`)

func validateRule(r Rule) error {
	if !ruleIDPattern.MatchString(r.ID) || !ruleMetricPattern.MatchString(r.Metric) || !ruleUnitPattern.MatchString(r.Unit) || (r.Direction != Above && r.Direction != Below) || (r.Severity != Warning && r.Severity != Critical) || r.Consecutive < 1 || r.Consecutive > 100 || r.RecoveryConsecutive < 1 || r.RecoveryConsecutive > 100 || math.IsNaN(r.Threshold) || math.IsInf(r.Threshold, 0) || math.IsNaN(r.Hysteresis) || math.IsInf(r.Hysteresis, 0) || r.Hysteresis < 0 {
		return errors.New("invalid alert rule")
	}
	if r.Direction == Above && r.Threshold-r.Hysteresis > r.Threshold || r.Direction == Below && r.Threshold+r.Hysteresis < r.Threshold {
		return errors.New("invalid hysteresis")
	}
	for _, w := range r.Windows {
		if w.StartMinute < 0 || w.StartMinute >= 1440 || w.EndMinute < 0 || w.EndMinute >= 1440 || w.StartMinute == w.EndMinute {
			return errors.New("invalid service window")
		}
		if w.TimeZone != "" {
			if _, err := time.LoadLocation(w.TimeZone); err != nil {
				return errors.New("invalid service-window timezone")
			}
		}
		for _, day := range w.Weekdays {
			if day < time.Sunday || day > time.Saturday {
				return errors.New("invalid service-window weekday")
			}
		}
	}
	return nil
}

func isViolation(r Rule, v float64) bool {
	if r.Direction == Above {
		return v > r.Threshold
	}
	return v < r.Threshold
}
func isRecovered(r Rule, v float64) bool {
	if r.Direction == Above {
		return v <= r.Threshold-r.Hysteresis
	}
	return v >= r.Threshold+r.Hysteresis
}
func windowOpen(w ServiceWindow, now time.Time) bool {
	loc := time.UTC
	if w.TimeZone != "" {
		parsed, err := time.LoadLocation(w.TimeZone)
		if err == nil {
			loc = parsed
		}
	}
	local := now.In(loc)
	minute := local.Hour()*60 + local.Minute()
	weekday := local.Weekday()
	contains := func(day time.Weekday) bool {
		if len(w.Weekdays) == 0 {
			return true
		}
		for _, d := range w.Weekdays {
			if d == day {
				return true
			}
		}
		return false
	}
	if w.StartMinute < w.EndMinute {
		return minute >= w.StartMinute && minute < w.EndMinute && contains(weekday)
	}
	if minute >= w.StartMinute {
		return contains(weekday)
	}
	if minute < w.EndMinute {
		return contains((weekday + 6) % 7)
	}
	return false
}

func validateObservation(device string, s *series.Sample) error {
	if device == "" || s == nil || s.Labels["device"] != device {
		return errors.New("invalid device observation")
	}
	return series.ValidateSamples([]series.Sample{*s})
}
