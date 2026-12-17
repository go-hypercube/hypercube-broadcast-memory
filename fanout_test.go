package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcasttest"
)

// event is a fixed completed envelope for observable delivery assertions.
func event() broadcast.Event {
	return broadcast.Event{ID: "id-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: []byte(`{"x":1}`)}
}

// newFanout registers a finite ownership join independent of test cancellation.
func newFanout(t *testing.T, o broadcast.FanoutOptions) *Fanout {
	t.Helper()
	if o.Namespace == "" {
		o.Namespace = "test"
	}
	f, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := f.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return f
}

// session opens an owned session and optionally subscribes to exact channels.
func session(t *testing.T, f *Fanout, channels ...string) broadcast.Subscription {
	t.Helper()
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), channels...); err != nil {
		t.Fatal(err)
	}
	return s
}

// recv returns the next event within a finite failure budget.
func recv(t *testing.T, s broadcast.Subscription) broadcast.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	e, err := s.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestMemoryConformance(t *testing.T) {
	broadcasttest.RunFanout(t, func(t *testing.T) broadcast.Fanout { t.Helper(); return newFanout(t, broadcast.FanoutOptions{}) })
}

func TestMemoryInstanceIsolation(t *testing.T) {
	a := newFanout(t, broadcast.FanoutOptions{})
	b := newFanout(t, broadcast.FanoutOptions{})
	s := session(t, b, "room:1")
	if err := a.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.ID = "from-b"
	if err := b.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if recv(t, s).ID != "from-b" {
		t.Fatal("separate instances communicated")
	}
}

func TestMemoryPayloadIsolation(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	a := session(t, f, "room:1")
	b := session(t, f, "room:1")
	e := event()
	if err := f.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	e.Data[5] = '9'
	first := recv(t, a)
	first.Data[5] = '8'
	if string(recv(t, b).Data) != `{"x":1}` {
		t.Fatal("cross-consumer data alias")
	}
}

func TestMemorySlowSubscriberDoesNotBlock(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{BufferEvents: 1})
	slow := session(t, f, "room:1")
	healthy := session(t, f, "room:1")
	for range 2 {
		if err := f.Publish(t.Context(), event()); err != nil {
			t.Fatal(err)
		}
		_ = recv(t, healthy)
	}
	if _, err := slow.Receive(t.Context()); !errors.Is(err, broadcast.ErrSlowConsumer) {
		t.Fatal(err)
	}
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	_ = recv(t, healthy)
}

func TestMemoryPublishCloseRace(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	s := session(t, f, "room:1")
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _ = f.Publish(t.Context(), event()) })
		wg.Go(func() { _ = s.Subscribe(t.Context(), "room:2"); _ = s.Unsubscribe(t.Context(), "room:2") })
	}
	wg.Go(func() { _ = f.Close(t.Context()) })
	wg.Wait()
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
