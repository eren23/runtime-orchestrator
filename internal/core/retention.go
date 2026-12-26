package core

import (
	"errors"
	"time"
)

const (
	CommandCloseRetention CommandKind = "close_for_retention"
	CommandPinEvidence    CommandKind = "pin_evidence"
)

var ErrContentUnavailable = errors.New("retained content unavailable")
var ErrExpired = errors.New("retained content expired")

// RetentionStatus describes application SQL evidence only. There is
// no S3 artifact store, but the scope value keeps the name application_sql_s3.
// The store does not set checked_at.
type RetentionStatus struct {
	Version         int        `json:"version"`
	Scope           string     `json:"scope"`
	Phase           string     `json:"phase"`
	ClosedAt        *time.Time `json:"closed_at"`
	ExpiresAt       *time.Time `json:"expires_at"`
	Pinned          bool       `json:"pinned"`
	PinState        string     `json:"pin_state"`
	PinReason       string     `json:"pin_reason"`
	ReplayAvailable bool       `json:"replay_available"`
	ReplayReason    string     `json:"replay_reason"`
	CheckedAt       *time.Time `json:"checked_at"`
	CleanupPending  bool       `json:"cleanup_pending"`
}
