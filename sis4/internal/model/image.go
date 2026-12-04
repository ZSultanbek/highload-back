package model

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"time"
)

type Status int16

const (
	StatusUnspecified Status = 0
	StatusPending     Status = 1
	StatusReady       Status = 2
	StatusDeleted     Status = 3
)

func (s Status) String() string {
	switch s {
	case StatusPending:
		return "PENDING"
	case StatusReady:
		return "READY"
	case StatusDeleted:
		return "DELETED"
	default:
		return "UNSPECIFIED"
	}
}

var (
	ErrNotFound        = errors.New("image not found")
	ErrInvalidArgument = errors.New("invalid argument")
	ErrRateLimited     = errors.New("rate limit exceeded")
	ErrBulkheadFull    = errors.New("concurrency bulkhead full")
	ErrCircuitOpen     = errors.New("dependency circuit breaker open")
)

// Image mirrors the T9 domain record from SIS #2 and SIS #3.
type Image struct {
	ID            string `json:"id"`
	OwnerID       string `json:"owner_id"`
	Bucket        string `json:"bucket"`
	ObjectKey     string `json:"object_key"`
	ContentType   string `json:"content_type"`
	SizeBytes     int64  `json:"size_bytes"`
	Width         int32  `json:"width"`
	Height        int32  `json:"height"`
	Checksum      string `json:"checksum"`
	Status        Status `json:"status"`
	CreatedAtMs   int64  `json:"created_at_unix_ms"`
	ProcessedAtMs int64  `json:"processed_at_unix_ms,omitempty"`
}

// ImageEvent is published to Kafka when an image metadata row is created.
type ImageEvent struct {
	EventID     string `json:"event_id"`
	Type        string `json:"type"` // "image.uploaded"
	ImageID     string `json:"image_id"`
	OwnerID     string `json:"owner_id"`
	Bucket      string `json:"bucket"`
	ObjectKey   string `json:"object_key"`
	ContentType string `json:"content_type"`
	SizeBytes   int64  `json:"size_bytes"`
	ProducedMs  int64  `json:"produced_ms"`
	Attempt     int    `json:"attempt"`
}

// DLQEvent wraps a failed ImageEvent routed to image.events.dlq.
type DLQEvent struct {
	Original  ImageEvent `json:"original"`
	Reason    string     `json:"reason"`
	FailedMs  int64      `json:"failed_ms"`
	WorkerPod string     `json:"worker_pod"`
}

// NewID generates a 48-bit ms timestamp + 80-bit random lexically time-sortable ID.
func NewID() string {
	var buf [16]byte
	ms := uint64(time.Now().UnixMilli())
	buf[0] = byte(ms >> 40)
	buf[1] = byte(ms >> 32)
	buf[2] = byte(ms >> 24)
	buf[3] = byte(ms >> 16)
	buf[4] = byte(ms >> 8)
	buf[5] = byte(ms)
	_, _ = rand.Read(buf[6:])
	return encodeB32Hex(buf[:])
}

func ObjectKey(id string) string {
	if len(id) >= 4 {
		return id[0:2] + "/" + id[2:4] + "/" + id
	}
	return id
}

func EncodeCursor(id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id))
}

func DecodeCursor(c string) (string, error) {
	if c == "" {
		return "", nil
	}
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func encodeB32Hex(src []byte) string {
	const alpha = "0123456789ABCDEFGHIJKLMNOPQRSTUV"
	out := make([]byte, 0, 26)
	var buf uint64
	var bits int
	for _, x := range src {
		buf = (buf << 8) | uint64(x)
		bits += 8
		for bits >= 5 {
			bits -= 5
			out = append(out, alpha[(buf>>uint(bits))&0x1f])
		}
	}
	if bits > 0 {
		out = append(out, alpha[(buf<<uint(5-bits))&0x1f])
	}
	return string(out)
}
