package postgres

import "encoding/json"

// Channel is the Postgres NOTIFY channel every write on a Backend publishes
// to, and every Listener subscribes to.
const Channel = "cinc_store_events"

// maxPayloadBytes leaves headroom under Postgres's 8000-byte NOTIFY payload
// limit.
const maxPayloadBytes = 7800

// Payload is the wire format sent over LISTEN/NOTIFY. It carries enough to
// locate the changed object, not its value: a NOTIFY payload is far too
// small for an arbitrary Chef document body, so a peer re-fetches the
// current value instead (see server/postgres_notify.go).
type Payload struct {
	InstanceID string `json:"i"`
	Org        string `json:"o"`
	Collection string `json:"c"` // "" with Deleted=true means "the whole org was dropped"
	Key        string `json:"k"`
	Deleted    bool   `json:"d"`
}

// encodePayload JSON-encodes p, reporting ok=false if it would not fit a
// single NOTIFY payload (an org/collection/key name near 8KB -- extremely
// unlikely). The caller skips the NOTIFY for that write rather than fail it:
// the write is still durable, just not incrementally propagated to peers
// until some other trigger (an org delete, a restart, the watermark safety
// net) picks it up.
func encodePayload(instanceID string, p Payload) ([]byte, bool) {
	p.InstanceID = instanceID
	data, err := json.Marshal(p)
	if err != nil || len(data) > maxPayloadBytes {
		return nil, false
	}
	return data, true
}

// decodePayload parses a raw NOTIFY payload, reporting ok=false if it is not
// one of ours (malformed, or from a future/older incompatible version).
func decodePayload(data []byte) (Payload, bool) {
	var p Payload
	if json.Unmarshal(data, &p) != nil {
		return Payload{}, false
	}
	return p, true
}
