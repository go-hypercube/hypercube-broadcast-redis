package redis

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/redis/go-redis/v9"
)

// queuedEvent owns one canonical envelope and its queue charge.
type queuedEvent struct {
	raw     []byte
	channel string
	size    int
}

// subscription owns one SDK demultiplexer and one cooperative cleanup owner.
// Only receiver calls SDK.Receive; public Receive waits on its separate bounded
// queue so per-call cancellation never changes the underlying session lifetime.
type subscription struct {
	fanout             *Fanout            // fanout is borrowed until cleanup finishes.
	connection         *connection        // connection is an independently owned single socket.
	native             *sdk.PubSub        // native is never exposed and never uses Channel helpers.
	life               context.Context    // life retains Open's context and the fanout lifetime.
	cancel             context.CancelFunc // cancel interrupts session owners, not borrowed fanout.
	stopFanout         func() bool        // stopFanout releases the fanout cancellation registration.
	fanoutCallbackDone chan struct{}      // fanoutCallbackDone joins an already-running cancellation callback.
	mu                 sync.Mutex         // mu guards terminal state, queue and membership/ack bookkeeping.
	terminal           error              // terminal has priority over every queued event.
	members            map[string]bool    // members contains exact logical acknowledged channels.
	topics             map[string]string  // topics maps physical topics to validated logical channels.
	queue              []queuedEvent      // queue owns independently mutable event Data.
	bytes              int                // bytes charges complete serialized envelope sizes, including overhead.
	notify             chan struct{}      // notify coalesces nonblocking data wakeups.
	gate               chan struct{}      // gate serializes complete acknowledged changes.
	pending            map[string]bool    // pending is the exact set of outstanding acknowledgments.
	pendingKind        string             // pendingKind distinguishes subscribe from unsubscribe.
	acknowledged       chan struct{}      // acknowledged closes only after every requested acknowledgment.
	receiverDone       chan struct{}      // receiverDone joins the sole SDK reader.
	joined             chan struct{}      // joined closes after receiver, changes and native client cleanup.
	changes            sync.WaitGroup     // changes retains ownership of callbacks/commands until return.
}

// Open proves a real backend connection using PING before starting the receiver.
// Establishment timeout never becomes the returned session's idle lifetime.
func (f *Fanout) Open(parent context.Context) (telemetryResult0 broadcast.Subscription, telemetryResult1 error) {
	parent, telemetryFinish := broadcast.StartOperation(parent, f.options.Fanout.Instrumentation, "open", "internal")
	defer telemetryFinish(&telemetryResult1)

	if err := f.begin(); err != nil {
		return nil, err
	}
	defer f.workers.Done()
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := f.operation(parent)
	defer cancel()
	c, err := f.newConnection(ctx)
	if err != nil {
		f.retire(c)
		return nil, classify("open", err, false, ctx)
	}
	native := c.client.Subscribe(ctx)
	stop := interruptOnCancel(ctx, c)
	err = native.Ping(ctx, "broadcast-ready")
	if err == nil {
		var reply any
		reply, err = native.ReceiveTimeout(ctx, f.options.Fanout.Timeout)
		if err == nil {
			pong, ok := reply.(*sdk.Pong)
			if !ok || pong.Payload != "broadcast-ready" {
				err = broadcast.ErrInvalidEvent
			}
		}
	}
	stop()
	if err != nil {
		_ = native.Close()
		f.retire(c)
		return nil, classify("open", err, false, ctx)
	}
	life, end := context.WithCancel(parent)
	s := &subscription{fanout: f, connection: c, native: native, life: life, cancel: end, members: make(map[string]bool), topics: make(map[string]string), notify: make(chan struct{}, 1), gate: make(chan struct{}, 1), receiverDone: make(chan struct{}), joined: make(chan struct{}), fanoutCallbackDone: make(chan struct{})}
	s.gate <- struct{}{}
	s.stopFanout = context.AfterFunc(f.life, func() { defer close(s.fanoutCallbackDone); end() })
	if f.life.Err() != nil {
		end()
	}
	// The still-active Open reservation prevents Wait racing these child owners.
	f.workers.Add(1)
	go s.receiver()
	go s.cleanup()
	return s, nil
}

// fail sets the first terminal cause, releases queued storage, and interrupts
// the lifetime. No borrowed callback or network method runs under the mutex.
func (s *subscription) fail(err error) {
	s.mu.Lock()
	if s.terminal == nil {
		s.terminal = err
		s.queue = nil
		s.bytes = 0
	}
	s.mu.Unlock()
	s.cancel()
}

// failure gives cancellation/closure priority over stale queued data.
func (s *subscription) failure() error {
	if err := s.life.Err(); err != nil {
		s.fail(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.terminal
}

// receiver owns all SDK reads and exact acknowledgment/message dispatch.
func (s *subscription) receiver() {
	defer close(s.receiverDone)
	for {
		value, err := s.native.Receive(s.life)
		if err != nil {
			s.fail(classify("receive", err, false, s.life))
			return
		}
		switch v := value.(type) {
		case *sdk.Subscription:
			s.mu.Lock()
			if s.pending == nil || v.Kind != s.pendingKind || !s.pending[v.Channel] {
				s.mu.Unlock()
				s.fail(safe("unexpected acknowledgment", broadcast.ErrInvalidEvent))
				return
			}
			delete(s.pending, v.Channel)
			logical := s.topics[v.Channel]
			if v.Kind == "subscribe" {
				s.members[logical] = true
			} else {
				delete(s.members, logical)
				delete(s.topics, v.Channel)
				s.discard(logical)
			}
			if len(s.pending) == 0 {
				close(s.acknowledged)
				s.pending = nil
			}
			s.mu.Unlock()
		case *sdk.Message:
			e, err := broadcast.DecodeEvent([]byte(v.Payload), s.fanout.options.Fanout.MaxEventBytes)
			if err != nil {
				s.fail(safe("decode ingress", broadcast.ErrUnavailable, err))
				return
			}
			topic, _ := broadcast.ChannelTopic(s.fanout.options.Fanout.Namespace, e.Channel)
			if topic != v.Channel {
				s.fail(safe("topic mismatch", broadcast.ErrInvalidEvent))
				return
			}
			canonical, err := broadcast.EncodeEvent(e, s.fanout.options.Fanout.MaxEventBytes)
			if err != nil {
				s.fail(err)
				return
			}
			s.mu.Lock()
			if s.terminal != nil {
				s.mu.Unlock()
				return
			}
			if !s.members[e.Channel] {
				s.mu.Unlock()
				continue
			}
			if len(s.queue) >= s.fanout.options.Fanout.BufferEvents || s.bytes > s.fanout.options.Fanout.BufferBytes-len(canonical) {
				s.mu.Unlock()
				s.fail(broadcast.ErrSlowConsumer)
				return
			}
			s.queue = append(s.queue, queuedEvent{raw: canonical, channel: e.Channel, size: len(canonical)})
			s.bytes += len(canonical)
			s.mu.Unlock()
			select {
			case s.notify <- struct{}{}:
			default:
			}
		default:
			s.fail(safe("unexpected frame", broadcast.ErrInvalidEvent))
			return
		}
	}
}

// cleanup owns interrupts and joins. A timed-out Close never releases callbacks
// still in use, and repeated Close can wait on the same joined channel.
func (s *subscription) cleanup() {
	defer s.fanout.workers.Done()
	<-s.life.Done()
	s.fail(s.life.Err())
	s.connection.interrupt()
	<-s.receiverDone
	s.changes.Wait()
	_ = s.native.Close()
	s.fanout.retire(s.connection)
	if !s.stopFanout() {
		<-s.fanoutCallbackDone
	}
	close(s.joined)
}

// Subscribe validates all inputs before one serialized acknowledged addition.
func (s *subscription) Subscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "subscribe", "internal")
	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, true, channels)
}

// Unsubscribe validates before acknowledged removal and queued-event discard.
func (s *subscription) Unsubscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "unsubscribe", "internal")

	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, false, channels)
}

// change owns the complete command/ack round trip, with all-or-terminal failure.
func (s *subscription) change(parent context.Context, add bool, channels []string) error {
	if err := s.failure(); err != nil {
		return err
	}
	requested := make(map[string]string, len(channels))
	for _, logical := range channels {
		topic, err := broadcast.ChannelTopic(s.fanout.options.Fanout.Namespace, logical)
		if err != nil {
			return err
		}
		requested[topic] = logical
	}
	s.mu.Lock()
	if s.terminal != nil {
		err := s.terminal
		s.mu.Unlock()
		return err
	}
	s.changes.Add(1)
	s.mu.Unlock()
	defer s.changes.Done()
	ctx, cancel := s.fanout.operation(parent)
	defer cancel()
	if err := acquire(ctx, s.gate); err != nil {
		s.fail(err)
		return err
	}
	defer func() { s.gate <- struct{}{} }()
	if err := s.failure(); err != nil {
		return err
	}
	s.mu.Lock()
	topics := make([]string, 0, len(requested))
	pending := make(map[string]bool)
	for topic, logical := range requested {
		if s.members[logical] == add {
			continue
		}
		topics = append(topics, topic)
		pending[topic] = true
		s.topics[topic] = logical
	}
	if len(topics) == 0 {
		s.mu.Unlock()
		return nil
	}
	s.pending = pending
	s.pendingKind = "unsubscribe"
	if add {
		s.pendingKind = "subscribe"
	}
	ack := make(chan struct{})
	s.acknowledged = ack
	s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		s.fail(err)
		return err
	}
	// Record cancellation before the transport interruption can wake Receive.
	// Otherwise its consequent I/O failure can win the first terminal cause.
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		s.fail(ctx.Err())
		s.connection.interrupt()
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
	}()
	var err error
	if add {
		err = s.native.Subscribe(ctx, topics...)
	} else {
		err = s.native.Unsubscribe(ctx, topics...)
	}
	if err != nil {
		s.fail(classify("change", err, false, ctx))
		return s.failure()
	}
	select {
	case <-ack:
		if err = s.failure(); err != nil {
			return err
		}
		return nil
	default:
	}
	select {
	case <-ack:
		return s.failure()
	case <-ctx.Done():
		s.fail(ctx.Err())
		return s.failure()
	case <-s.life.Done():
		return s.failure()
	}
}

// discard removes all queued events for a removed logical channel under mu.
func (s *subscription) discard(channel string) {
	kept := s.queue[:0]
	for _, q := range s.queue {
		if q.channel == channel {
			s.bytes -= q.size
		} else {
			kept = append(kept, q)
		}
	}
	clear(s.queue[len(kept):])
	s.queue = kept
	if len(s.queue) == 0 {
		s.queue = nil
	}
}

// Receive waits independently of the native receiver. Delivered Data belongs to
// this caller; a canceled receive call never invalidates a healthy session.
func (s *subscription) Receive(ctx context.Context) (telemetryResult0 broadcast.Event, telemetryResult1 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "receive", "internal")
	defer telemetryFinish(&telemetryResult1)

	for {
		if err := s.failure(); err != nil {
			return broadcast.Event{}, err
		}
		if err := ctx.Err(); err != nil {
			return broadcast.Event{}, err
		}
		s.mu.Lock()
		if s.terminal != nil {
			err := s.terminal
			s.mu.Unlock()
			return broadcast.Event{}, err
		}
		if len(s.queue) > 0 {
			q := s.queue[0]
			s.queue[0] = queuedEvent{}
			s.queue = s.queue[1:]
			s.bytes -= q.size
			if len(s.queue) == 0 {
				s.queue = nil
			}
			s.mu.Unlock()
			return broadcast.DecodeEvent(q.raw, s.fanout.options.Fanout.MaxEventBytes)
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return broadcast.Event{}, ctx.Err()
		case <-s.life.Done():
		case <-s.notify:
		}
	}
}

// Close interrupts and joins this session only, preserving borrowed fanout use.
func (s *subscription) Close(ctx context.Context) error {
	s.fail(broadcast.ErrClosed)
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

// Compile-time assertions keep the complete public driver contracts visible.
var _ broadcast.Subscription = (*subscription)(nil)
