package memory

import (
	"errors"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func TestMemoryByteBoundary(t *testing.T) {
	raw, err := broadcast.EncodeEvent(event(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	f := newFanout(t, broadcast.FanoutOptions{MaxEventBytes: len(raw), BufferBytes: len(raw), BufferEvents: 2})
	s := session(t, f, "room:1")
	if err = f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	_ = recv(t, s)
	if err = f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if err = f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Receive(t.Context()); !errors.Is(err, broadcast.ErrSlowConsumer) {
		t.Fatal("byte overflow failed", err)
	}
}

func TestMemoryUnsubscribeDropsRemovedQueue(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	s := session(t, f, "room:1", "room:2")
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if err := s.Unsubscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.Channel = "room:2"
	if err := f.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if recv(t, s).Channel != "room:2" {
		t.Fatal("removed channel remained queued")
	}
}
