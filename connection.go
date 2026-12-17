package redis

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/redis/go-redis/v9"
)

// connection owns one lazy SDK client and at most one successfully dialed socket.
// Native reconnect attempts fail closed. Each publication may replace a failed
// publishing owner, but no call ever retries its previous publication.
type connection struct {
	submitted   atomic.Bool // submitted records the actual PUBLISH write boundary.
	client      *sdk.Client // client is private; no public escape or shared SDK pool.
	used        atomic.Bool // used permanently rejects replacement socket admission.
	mu          sync.Mutex  // mu protects socket publication against concurrent interrupt.
	socket      net.Conn    // socket is raw, or verified TLS, before framing decoration.
	interrupted bool        // interrupted prevents sockets arriving after cancellation.
	closeOnce   sync.Once   // closeOnce releases the native client exactly once.
}

// newConnection registers ownership, prepares the physical transport under the
// public operation reservation, and only then constructs the SDK client. Native
// queuedNewConn workers must never execute borrowed dialers or TLS callbacks.
func (f *Fanout) newConnection(ctx context.Context) (*connection, error) {
	c := &connection{}
	f.mu.Lock()
	f.connections[c] = true
	closed := f.closed
	f.mu.Unlock()
	if closed {
		c.interrupt()
		return c, broadcast.ErrClosed
	}
	n := f.options.ClientOptions
	network := n.Network
	if network == "" {
		network = "tcp"
	}
	var raw net.Conn
	var err error
	if dial := n.Dialer; dial != nil {
		raw, err = dial(ctx, network, n.Addr)
	} else {
		raw, err = (&net.Dialer{}).DialContext(ctx, network, n.Addr)
	}
	if err != nil {
		return c, safe("dial", err)
	}
	c.mu.Lock()
	interrupted := c.interrupted
	if !interrupted {
		c.socket = raw
	}
	c.mu.Unlock()
	if interrupted || ctx.Err() != nil {
		_ = raw.Close()
		return c, safe("dial canceled", broadcast.ErrClosed, ctx.Err())
	}
	if config := n.TLSConfig; config != nil {
		snapshot := config.Clone()
		if snapshot.ServerName == "" {
			host, _, err := net.SplitHostPort(n.Addr)
			if err != nil {
				_ = raw.Close()
				return c, safe("TLS endpoint", err)
			}
			snapshot.ServerName = host
		}
		secure := tls.Client(raw, snapshot)
		if err = secure.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return c, safe("TLS handshake", err)
		}
		raw = secure
	}
	if err = ctx.Err(); err != nil {
		_ = raw.Close()
		return c, err
	}
	prepared := newIngress(&observedConn{Conn: raw, submitted: &c.submitted}, f.options.Fanout.MaxEventBytes)
	n.Dialer = func(dialCtx context.Context, _, _ string) (net.Conn, error) {
		if !c.used.CompareAndSwap(false, true) {
			return &failedConn{cause: broadcast.ErrClosed}, nil
		}
		c.mu.Lock()
		interrupted := c.interrupted
		c.mu.Unlock()
		if interrupted || dialCtx.Err() != nil {
			return &failedConn{cause: safe("transport handoff", broadcast.ErrClosed, dialCtx.Err())}, nil
		}
		return prepared, nil
	}
	c.client = sdk.NewClient(&n)
	return c, nil
}

// interrupt stops socket I/O without releasing dependencies still in use.
func (c *connection) interrupt() {
	c.mu.Lock()
	c.interrupted = true
	socket := c.socket
	c.mu.Unlock()
	if socket != nil {
		_ = socket.Close()
	}
}

// close releases native resources only after their users have joined.
func (c *connection) close() {
	c.closeOnce.Do(func() {
		c.interrupt()
		if c.client != nil {
			_ = c.client.Close()
		}
	})
}

// retire closes an unused owner and releases its registry reference.
func (f *Fanout) retire(c *connection) {
	c.close()
	f.mu.Lock()
	delete(f.connections, c)
	f.mu.Unlock()
}

// interruptOnCancel owns and joins its small cancellation callback. Stopping it
// before a successful phase returns prevents a temporary context ending a session.
func interruptOnCancel(ctx context.Context, c *connection) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.interrupt() })
	return func() {
		if !stop() {
			<-done
		}
	}
}

// acquire serializes operations under the caller's cancellation budget.
func acquire(ctx context.Context, gate chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		if err := ctx.Err(); err != nil {
			gate <- struct{}{}
			return err
		}
		return nil
	}
}

// observedConn marks submission only when the SDK actually starts a PUBLISH
// write. Handshake, pool checks and rejected replacement dials are not submission.
type observedConn struct {
	net.Conn               // Conn is the verified plaintext connection above TLS.
	submitted *atomic.Bool // submitted belongs to the serialized publisher owner.
}

func (c *observedConn) Write(p []byte) (int, error) {
	if bytes.HasPrefix(p, []byte("*3\r\n$7\r\npublish\r\n")) {
		c.submitted.Store(true)
	}
	return c.Conn.Write(p)
}

// failedConn converts owned dial refusal into an immediate initialization I/O
// failure. The SDK pool otherwise launches an unjoinable background tryDial
// worker on a Dialer error, even with command retries disabled. This adapter
// never creates a transport, cannot send PUBLISH, and preserves diagnostic causes.
type failedConn struct{ cause error }

func (c *failedConn) Read([]byte) (int, error)       { return 0, c.cause }
func (c *failedConn) Write([]byte) (int, error)      { return 0, c.cause }
func (*failedConn) Close() error                     { return nil }
func (*failedConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*failedConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*failedConn) SetDeadline(time.Time) error      { return nil }
func (*failedConn) SetReadDeadline(time.Time) error  { return nil }
func (*failedConn) SetWriteDeadline(time.Time) error { return nil }
