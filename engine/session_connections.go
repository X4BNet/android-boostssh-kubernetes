package kubernetes

import (
	"context"
	"net"
	"sync"
)

// sessionConnections owns sockets created by every client copied from a
// session's REST config, including scoped discovery and Helm. Upgraded streams
// keep their existing operation-context cancellation.
type sessionConnections struct {
	dial        func(context.Context, string, string) (net.Conn, error)
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	closed      bool
	connections map[*sessionConnection]struct{}
	pending     sync.WaitGroup
	closeOnce   sync.Once
}

func newSessionConnections(dial func(context.Context, string, string) (net.Conn, error)) *sessionConnections {
	ctx, cancel := context.WithCancel(context.Background())
	return &sessionConnections{dial: dial, ctx: ctx, cancel: cancel, connections: make(map[*sessionConnection]struct{})}
}

func (o *sessionConnections) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil, context.Canceled
	}
	// Close sets closed under this mutex before waiting, so no Add races Wait.
	o.pending.Add(1)
	o.mu.Unlock()
	defer o.pending.Done()
	dialCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(o.ctx, cancel)
	defer func() { stop(); cancel() }()
	raw, err := o.dial(dialCtx, network, address)
	if err != nil {
		return nil, err
	}
	conn := &sessionConnection{Conn: raw, owner: o}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		_ = raw.Close()
		return nil, context.Canceled
	}
	o.connections[conn] = struct{}{}
	o.mu.Unlock()
	return conn, nil
}

func (o *sessionConnections) Close() {
	o.closeOnce.Do(func() {
		o.mu.Lock()
		o.closed = true
		connections := make([]*sessionConnection, 0, len(o.connections))
		for conn := range o.connections {
			connections = append(connections, conn)
		}
		o.mu.Unlock()
		o.cancel()
		for _, conn := range connections {
			_ = conn.Close()
		}
		// A dial admitted before closed must finish cancellation/late-socket cleanup.
		o.pending.Wait()
	})
}

type sessionConnection struct {
	net.Conn
	owner      *sessionConnections
	closeOnce  sync.Once
	closeError error
}

func (c *sessionConnection) Close() error {
	c.closeOnce.Do(func() {
		c.closeError = c.Conn.Close()
		// Keep registration while Close is in flight. Another owner Close must wait
		// on this same once instead of observing an empty registry prematurely.
		c.owner.mu.Lock()
		delete(c.owner.connections, c)
		c.owner.mu.Unlock()
	})
	return c.closeError
}
