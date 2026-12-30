package memory

import (
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// TestTraceCarrierMemory verifies per-consumer metadata ownership.
func TestTraceCarrierMemory(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	a := session(t, f, "room:1")
	b := session(t, f, "room:1")
	e := event()
	e.Carrier = map[string]string{"traceparent": "parent"}
	if err := f.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	e.Carrier["traceparent"] = "changed"
	first := recv(t, a)
	if first.Carrier["traceparent"] != "parent" {
		t.Fatal("publisher carrier alias")
	}
	first.Carrier["traceparent"] = "consumer"
	if recv(t, b).Carrier["traceparent"] != "parent" {
		t.Fatal("subscriber carrier alias")
	}
}
