package transport

import (
	"errors"
	"net"
	"sync"
	"fmt"
)

type Listener struct {
	ln      net.Listener
	handler func(net.Conn)
	mu sync.Mutex
	conns map[net.Conn]struct{}
	wg sync.WaitGroup
	closed bool
	closeOnce sync.Once
	closeErr error
}

func NewListener(addr string, handler func(net.Conn)) (*Listener, error) {
	if handler == nil {
		return nil, errors.New("nil connection handler")
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("creating TCP listener: %w", err)
	}

	return &Listener{
		ln:      ln,
		handler: handler,
		conns:   make(map[net.Conn]struct{}),
	}, nil
}


func (l *Listener) Addr() net.Addr { 
  return l.ln.Addr() 
  }

func (l *Listener) Serve() error {
	for {
		conn, err := l.ln.Accept()
		if err != nil {
			l.mu.Lock()
			closed := l.closed
			l.mu.Unlock()

			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}

			return fmt.Errorf("accepting connection: %w", err)
		}

		l.mu.Lock()

		if l.closed {
			l.mu.Unlock()
			conn.Close()
			return nil
		}

		l.conns[conn] = struct{}{}
		l.wg.Add(1)
		l.mu.Unlock()

		go l.handle(conn)
	}
}

func (l *Listener) handle(conn net.Conn) {
	defer l.wg.Done()
	defer conn.Close()

	defer func() {
		l.mu.Lock()
		delete(l.conns, conn)
		l.mu.Unlock()
	}()

	l.handler(conn)
}

func (l *Listener) Close() error {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true

		l.closeErr = l.ln.Close()

		for conn := range l.conns {
			_ = conn.Close()
		}

		l.mu.Unlock()

		l.wg.Wait()
	})

	return l.closeErr
}
