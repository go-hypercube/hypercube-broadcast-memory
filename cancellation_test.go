package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func TestPublicationGateWaitIsCancellable(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	<-f.gate
	defer f.release()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := f.Publish(ctx, event()); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal(err)
	}
}

func TestCloseTimeoutRetainsOwnerAndStopsAdmission(t *testing.T) {
	f := newFanout(t, broadcast.FanoutOptions{})
	s := session(t, f, "room:1")
	<-f.gate
	var once sync.Once
	release := func() { once.Do(f.release) }
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := f.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("stalled owner reported joined", err)
	}
	if len(f.sessions) != 1 {
		t.Fatal("running owner released prematurely")
	}
	if err := f.Publish(t.Context(), event()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
	if _, err := f.Open(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
	if err := s.Subscribe(t.Context(), "next"); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
	if _, err := s.Receive(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
	release()
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
