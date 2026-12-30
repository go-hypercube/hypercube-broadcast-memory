package memory

import (
	"context"
	"sync/atomic"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// terminalState carries the first failure without printing caller information.
type terminalState struct {
	// err is a fixed sentinel or context error, never raw payload/backend text.
	err error
}

// subscription owns a bounded queue and one joinable lifecycle watcher. All
// memberships/queue fields require fanout.gate; termination uses atomic fencing.
type subscription struct {
	// fanout owns registry state and shutdown.
	fanout *Fanout
	// life is Open's retained context, never an establishment timeout.
	life context.Context
	// channels is exact acknowledged local membership under the fanout gate.
	channels map[string]bool
	// queue contains only owned serialized events, bounded by count and bytes.
	queue []queuedEvent
	// bytes charges complete canonical encodings in queue.
	bytes int
	// notify wakes the single Receive caller without blocking publishers.
	notify chan struct{}
	// terminal records the first permanent session error atomically.
	terminal atomic.Pointer[terminalState]
	// done is closed by the first invalidation and has priority over queued data.
	done chan struct{}
	// joined closes after cleanup under the registry gate; no owned work remains.
	joined chan struct{}
}

// invalidate fences queued delivery immediately, then wakes the cleanup owner.
func (s *subscription) invalidate(err error) {
	if s.terminal.CompareAndSwap(nil, &terminalState{err: err}) {
		close(s.done)
	}
}

// failure observes lifetime/shutdown before returning the terminal category.
func (s *subscription) failure() error {
	if err := s.life.Err(); err != nil {
		s.invalidate(err)
	}
	if s.fanout.closed.Load() {
		s.invalidate(broadcast.ErrClosed)
	}
	if terminal := s.terminal.Load(); terminal != nil {
		return terminal.err
	}
	return nil
}

// watch is the session's only owned goroutine, interrupted by any termination.
// It releases queue/membership references and unregisters before signaling join.
func (s *subscription) watch() {
	select {
	case <-s.life.Done():
		s.invalidate(s.life.Err())
	case <-s.fanout.shutdown:
		s.invalidate(broadcast.ErrClosed)
	case <-s.done:
	}
	// Internal cleanup has no external calls and holds the gate only briefly.
	_ = s.fanout.acquire(context.Background())
	s.queue = nil
	s.bytes = 0
	s.channels = nil
	delete(s.fanout.sessions, s)
	close(s.joined)
	s.fanout.release()
}

// Subscribe atomically validates and acknowledges exact in-process additions.
func (s *subscription) Subscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Instrumentation, "subscribe", "internal")
	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, true, channels)
}

// Unsubscribe acknowledges removals and discards their queued events.
func (s *subscription) Unsubscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Instrumentation, "unsubscribe", "internal")
	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, false, channels)
}

// change serializes all validated changes. Cancellation invalidates the session
// even if the gate could not be acquired; no ambiguous membership survives.
func (s *subscription) change(ctx context.Context, add bool, channels []string) error {
	if err := s.failure(); err != nil {
		return err
	}
	unique := make(map[string]bool, len(channels))
	for _, channel := range channels {
		if _, err := broadcast.ChannelTopic(s.fanout.options.Namespace, channel); err != nil {
			return err
		}
		unique[channel] = true
	}
	ctx, cancel := context.WithTimeout(ctx, s.fanout.options.Timeout)
	defer cancel()
	if err := s.fanout.acquire(ctx); err != nil {
		s.invalidate(err)
		return err
	}
	defer s.fanout.release()
	if err := s.failure(); err != nil {
		return err
	}
	for channel := range unique {
		if add {
			s.channels[channel] = true
		} else {
			delete(s.channels, channel)
		}
	}
	if !add {
		s.discardChannels(unique)
	}
	return nil
}

// Receive returns independent Data to one caller, prioritizing terminal state.
// Canceling this ctx leaves an otherwise healthy session usable.
func (s *subscription) Receive(ctx context.Context) (telemetryResult0 broadcast.Event, telemetryResult1 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Instrumentation, "receive", "internal")
	defer telemetryFinish(&telemetryResult1)

	for {
		if err := s.failure(); err != nil {
			return broadcast.Event{}, err
		}
		gateCtx, cancel := context.WithTimeout(ctx, s.fanout.options.Timeout)
		err := s.fanout.acquire(gateCtx)
		cancel()
		if err != nil {
			return broadcast.Event{}, err
		}
		if err = s.failure(); err != nil {
			s.fanout.release()
			return broadcast.Event{}, err
		}
		if len(s.queue) > 0 {
			q := s.queue[0]
			s.queue[0] = queuedEvent{}
			s.queue = s.queue[1:]
			s.bytes -= len(q.raw)
			if len(s.queue) == 0 {
				s.queue = nil
			}
			s.fanout.release()
			return broadcast.DecodeEvent(q.raw, s.fanout.options.MaxEventBytes)
		}
		s.fanout.release()
		select {
		case <-s.done:
		case <-s.fanout.shutdown:
		case <-s.life.Done():
		case <-s.notify:
		case <-ctx.Done():
			return broadcast.Event{}, ctx.Err()
		}
	}
}

// Close invalidates this session and joins its watcher within ctx's budget.
func (s *subscription) Close(ctx context.Context) error {
	s.invalidate(broadcast.ErrClosed)
	select {
	case <-s.joined:
		return nil
	default:
	}
	select {
	case <-s.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
