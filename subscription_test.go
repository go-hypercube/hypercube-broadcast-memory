package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func TestMemoryOptionsAndCanceledOpen(t *testing.T) {
	for _, o := range []broadcast.FanoutOptions{{}, {Namespace: "bad*"}, {Namespace: "app", BufferBytes: 1}} {
		if _, err := New(o); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
	f := newFanout(t, broadcast.FanoutOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.Open(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestMemoryLifetimeCleanup(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	life, cancel := context.WithCancel(t.Context())
	s, err := f.Open(life)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	returned := make(chan error, 1)
	go func() { close(entered); _, err := s.Receive(t.Context()); returned <- err }()
	<-entered
	cancel()
	ctx, done := context.WithTimeout(t.Context(), time.Second)
	defer done()
	select {
	case err := <-returned:
		if err == nil {
			t.Fatal("receive survived lifetime")
		}
	case <-ctx.Done():
		t.Fatal("receive did not join")
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
