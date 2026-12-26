package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Sentinel errors returned by event codec validation.
var (
	ErrUnknownEventType  = errors.New("events: unknown event type")
	ErrUnsupportedSchema = errors.New("events: unsupported schema version")
)

// NewEnvelope builds an Envelope using the current schema version for typ.
func NewEnvelope(seq uint64, typ Type, ts time.Time, payload any) (Envelope, error) {
	ver, ok := CurrentSchemaVersions[typ]
	if !ok {
		return Envelope{}, fmt.Errorf("%w: %q", ErrUnknownEventType, typ)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		Seq:           seq,
		Type:          typ,
		SchemaVersion: ver,
		TS:            ts,
		Payload:       raw,
	}, nil
}

// ValidateSchema checks that typ is known and schemaVersion is supported.
func ValidateSchema(typ Type, schemaVersion int) error {
	maxVer, ok := CurrentSchemaVersions[typ]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownEventType, typ)
	}
	if schemaVersion <= 0 || schemaVersion > maxVer {
		return fmt.Errorf("%w: event %q schema_version %d (max supported %d)", ErrUnsupportedSchema, typ, schemaVersion, maxVer)
	}
	return nil
}

// Encode serializes an Envelope to JSON without HTML escaping.
func Encode(env Envelope) ([]byte, error) {
	if err := ValidateSchema(env.Type, env.SchemaVersion); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(env); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// Decode deserializes a JSON Envelope using UseNumber and validates its event
// type and per-event schema_version.
func Decode(raw []byte) (Envelope, error) {
	var env Envelope
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&env); err != nil {
		return Envelope{}, err
	}
	if err := ValidateSchema(env.Type, env.SchemaVersion); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

// DecodePayload decodes an envelope's JSON payload using UseNumber.
func DecodePayload[T any](env Envelope) (T, error) {
	var out T
	dec := json.NewDecoder(bytes.NewReader(env.Payload))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return out, fmt.Errorf("events: decode %s payload: %w", env.Type, err)
	}
	return out, nil
}
