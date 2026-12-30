package memory

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// Fanout owns isolated membership and bounded per-session encoded queues.
// One lifetime watcher per session clears its resources on termination; Close
// interrupts all watchers and joins them within the caller's budget.
type Fanout struct {
	// options is an immutable normalized snapshot.
	options broadcast.FanoutOptions
	// gate serializes in-memory mutations; acquisition is context aware.
	gate chan struct{}
	// sessions contains sessions whose lifecycle cleanup has not completed.
	sessions map[*subscription]struct{}
	// closed prevents admission as soon as Close begins, even if its join times out.
	closed atomic.Bool
	// closeOnce closes shutdown exactly once.
	closeOnce sync.Once
	// shutdown interrupts all existing session owners.
	shutdown chan struct{}
}

// New validates and snapshots options without workers, network I/O or fallback.
func New(o broadcast.FanoutOptions) (*Fanout, error) {
	o, err := o.Normalize()
	if err != nil {
		return nil, err
	}
	f := &Fanout{options: o, gate: make(chan struct{}, 1), sessions: make(map[*subscription]struct{}), shutdown: make(chan struct{})}
	f.gate <- struct{}{}
	return f, nil
}

// acquire waits for exclusive state ownership within ctx's budget.
func (f *Fanout) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.gate:
		if err := ctx.Err(); err != nil {
			f.release()
			return err
		}
		return nil
	}
}

// release returns exclusive state ownership and never blocks.
func (f *Fanout) release() { f.gate <- struct{}{} }

// Publish validates once, then admits independent encoded bytes to matching
// bounded queues. Only an overflowing session terminates; publication proceeds.
func (f *Fanout) Publish(ctx context.Context, e broadcast.Event) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, f.options.Instrumentation, "publish", "producer")
	defer telemetryFinish(&telemetryResult0)

	if f.closed.Load() {
		return broadcast.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, f.options.Timeout)
	defer cancel()
	raw, err := broadcast.EncodeEvent(e, f.options.MaxEventBytes)
	if err != nil {
		return err
	}
	if err = f.acquire(ctx); err != nil {
		return err
	}
	defer f.release()
	if f.closed.Load() {
		return broadcast.ErrClosed
	}
	for s := range f.sessions {
		if s.failure() != nil {
			continue
		}
		if !s.channels[e.Channel] {
			continue
		}
		if len(s.queue) >= f.options.BufferEvents || s.bytes > f.options.BufferBytes-len(raw) {
			s.invalidate(broadcast.ErrSlowConsumer)
			continue
		}
		s.queue = append(s.queue, queuedEvent{channel: e.Channel, raw: bytes.Clone(raw)})
		s.bytes += len(raw)
		select {
		case s.notify <- struct{}{}:
		default:
		}
	}
	return nil
}

// Open creates an independently owned session. ctx is retained as its lifetime;
// a separate operation budget bounds only admission to the in-memory registry.
func (f *Fanout) Open(life context.Context) (telemetryResult0 broadcast.Subscription, telemetryResult1 error) {
	life, telemetryFinish := broadcast.StartOperation(life, f.options.Instrumentation, "open", "internal")
	defer telemetryFinish(&telemetryResult1)

	if f.closed.Load() {
		return nil, broadcast.ErrClosed
	}
	if err := life.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(life, f.options.Timeout)
	defer cancel()
	if err := f.acquire(ctx); err != nil {
		return nil, err
	}
	defer f.release()
	if f.closed.Load() {
		return nil, broadcast.ErrClosed
	}
	s := &subscription{fanout: f, life: life, channels: make(map[string]bool), notify: make(chan struct{}, 1), done: make(chan struct{}), joined: make(chan struct{})}
	f.sessions[s] = struct{}{}
	go s.watch()
	return s, nil
}

// Close stops admission, interrupts all sessions, and joins remaining lifecycle
// owners. A timed-out call retains ownership and a later Close continues joining.
func (f *Fanout) Close(ctx context.Context) error {
	f.closed.Store(true)
	f.closeOnce.Do(func() { close(f.shutdown) })
	if err := f.acquire(ctx); err != nil {
		return err
	}
	pending := make([]*subscription, 0, len(f.sessions))
	for s := range f.sessions {
		s.invalidate(broadcast.ErrClosed)
		pending = append(pending, s)
	}
	f.release()
	for _, s := range pending {
		select {
		case <-s.joined:
			continue
		default:
		}
		select {
		case <-s.joined:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
