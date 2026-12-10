package models

import (
	"time"

	"github.com/segmentio/kafka-go"
)

type EventType string

const (
	ProductView  EventType = "product_view"
	AddToCart    EventType = "add_to_cart"
	Purchase     EventType = "purchase"
	StockUpdated EventType = "stock_updated"
)

type Event struct {
	EventID   string    `json:"event_id"`
	TraceID   string    `json:"trace_id"`
	EventType EventType `json:"event_type"`
	ProductID string    `json:"product_id"`
	Timestamp time.Time `json:"timestamp"`
	Quantity  *int      `json:"quantity,omitempty"`
	NewStock  *int      `json:"new_stock,omitempty"`
}

type ProcessedEvent struct {
	Event        Event
	KafkaMessage kafka.Message
}
