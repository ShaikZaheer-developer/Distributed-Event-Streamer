package models

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"
)

// Event represents a generic wrapper for stream events
type Event struct {
	EventID    string    `json:"event_id"`
	Timestamp  time.Time `json:"timestamp"`
	Type       string    `json:"type"` // "telemetry" or "transaction"
	SequenceID int64     `json:"sequence_id"`
	Checksum   string    `json:"checksum"`

	// Telemetry specific fields
	DeviceID    string  `json:"device_id,omitempty"`
	Temperature float64 `json:"temperature,omitempty"`
	Humidity    float64 `json:"humidity,omitempty"`

	// Transaction specific fields
	AccountID      string  `json:"account_id,omitempty"`
	Amount         float64 `json:"amount,omitempty"`
	CreditCardType string  `json:"credit_card_type,omitempty"`
	Merchant       string  `json:"merchant,omitempty"`
	Status         string  `json:"status,omitempty"`
}

// CalculateChecksum generates a SHA-256 checksum based on key fields
func (e *Event) CalculateChecksum() string {
	var input string
	if e.Type == "telemetry" {
		input = fmt.Sprintf("%s:%s:%s:%d:%.2f:%.2f",
			e.EventID, e.Timestamp.Format(time.RFC3339), e.DeviceID, e.SequenceID, e.Temperature, e.Humidity)
	} else {
		input = fmt.Sprintf("%s:%s:%s:%d:%.2f:%s:%s",
			e.EventID, e.Timestamp.Format(time.RFC3339), e.AccountID, e.SequenceID, e.Amount, e.CreditCardType, e.Merchant)
	}
	hash := sha256.Sum256([]byte(input))
	return fmt.Sprintf("%x", hash)
}

// ValidateChecksum checks if the event's checksum matches the calculated one
func (e *Event) ValidateChecksum() bool {
	if e.Checksum == "" {
		return false
	}
	return e.CalculateChecksum() == e.Checksum
}

// AnomalyReport represents a detected system or payload anomaly
type AnomalyReport struct {
	EventID     string    `json:"event_id"`
	Timestamp   time.Time `json:"timestamp"`
	Type        string    `json:"type"` // "integrity_error", "sequence_gap", "value_anomaly"
	Description string    `json:"description"`
	Severity    string    `json:"severity"` // "low", "medium", "high"
	Metadata    string    `json:"metadata"`
}

// SimulatorSettings outlines configuration options for the live simulator
type SimulatorSettings struct {
	Running      bool    `json:"running"`
	IntervalMs   int     `json:"interval_ms"`
	AnomalyRate  float64 `json:"anomaly_rate"`  // 0.0 - 1.0
	CorruptRate  float64 `json:"corrupt_rate"`  // 0.0 - 1.0 (corrupts checksum/fields)
	GapRate      float64 `json:"gap_rate"`      // 0.0 - 1.0 (skips sequence numbers)
	EventTypeMix string  `json:"event_type_mix"` // "telemetry", "transaction", "both"
}

// SystemMetrics encapsulates metrics exposed by the consumer group
type SystemMetrics struct {
	TotalProcessed   int64              `json:"total_processed"`
	TotalTelemetry   int64              `json:"total_telemetry"`
	TotalTransaction int64              `json:"total_transaction"`
	TotalAnomalies   int64              `json:"total_anomalies"`
	Throughput       float64            `json:"throughput"` // events per sec
	AvgLatencyMs     float64            `json:"avg_latency_ms"`
	ActiveConsumers  int                `json:"active_consumers"`
	TopicLag         map[string]int64   `json:"topic_lag"`
	LastEventTime    time.Time          `json:"last_event_time"`
	DeviceSequences  map[string]int64   `json:"device_sequences"`
}
