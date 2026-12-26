package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	urlpkg "net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// forwarder is a loopback TCP relay to the test database.
// While stall is set, it accepts a connection and sends nothing.
type forwarder struct {
	listener net.Listener
	stall    atomic.Bool
	mu       sync.Mutex
	conns    []net.Conn
}

func forward(listener net.Listener, target string) *forwarder {
	f := &forwarder{listener: listener}
	go func() {
		for {
			c, e := listener.Accept()
			if e != nil {
				return
			}
			f.keep(c)
			if f.stall.Load() {
				continue
			}
			up, e := net.Dial("tcp", target)
			if e != nil {
				c.Close()
				continue
			}
			f.keep(up)
			go func() { io.Copy(up, c); up.Close() }()
			go func() { io.Copy(c, up); c.Close() }()
		}
	}()
	return f
}
func (f *forwarder) keep(c net.Conn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conns = append(f.conns, c)
}
func (f *forwarder) close() {
	f.listener.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		c.Close()
	}
}

// A connection attempt that gets no answer must free its pool slot after the connect time.
func TestReadyRecoversAfterStalledConnects(t *testing.T) {
	_, direct := database(t)
	for _, v := range []struct {
		name, connectTimeout string
		bound                time.Duration
	}{{"default connect time", "", 10 * time.Second}, {"connect_timeout of the URL wins", "1", 3 * time.Second}} {
		t.Run(v.name, func(t *testing.T) {
			u, e := urlpkg.Parse(direct)
			if e != nil {
				t.Fatal(e)
			}
			listener, e := net.Listen("tcp", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			f := forward(listener, u.Host)
			u.Host = listener.Addr().String()
			if v.connectTimeout != "" {
				q := u.Query()
				q.Set("connect_timeout", v.connectTimeout)
				u.RawQuery = q.Encode()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			s, e := openCapped(ctx, u.String(), 2)
			if e != nil {
				f.close()
				t.Fatal(e)
			}
			// Close waits for each attempt. The forwarder closes first, so a stalled attempt ends.
			defer func() { f.close(); s.Close() }()
			ready := func() error {
				short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
				defer stop()
				return s.Ready(short)
			}
			if e = ready(); e != nil {
				t.Fatal(e)
			}
			s.pool.Reset()
			for s.pool.Stat().TotalConns() != 0 {
				if ctx.Err() != nil {
					t.Fatal("the pool kept a connection after Reset")
				}
				time.Sleep(10 * time.Millisecond)
			}
			f.stall.Store(true)
			for limit := time.Now().Add(5 * time.Second); s.pool.Stat().ConstructingConns() != 2; {
				if time.Now().After(limit) {
					t.Fatalf("stalled attempts: got %d want 2", s.pool.Stat().ConstructingConns())
				}
				if ready() == nil {
					t.Fatal("Ready passed through a forwarder that sends nothing")
				}
			}
			f.stall.Store(false)
			start := time.Now()
			for ready() != nil {
				if time.Since(start) > v.bound {
					t.Fatalf("Ready did not pass in %s after the database accepted connections again: %d attempts hold the 2 slots", v.bound, s.pool.Stat().ConstructingConns())
				}
			}
			t.Logf("Ready passed %s after the database accepted connections again", time.Since(start).Round(time.Millisecond))
		})
	}
}

// 18 is TCP_USER_TIMEOUT. Package syscall does not name it on each platform.
func TestOpenSetsTCPUserTimeout(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("TCP_USER_TIMEOUT is a Linux socket option")
	}
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, e := s.pool.Acquire(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Release()
	// With TLS the connection of pgx is not the connection of openCapped.
	wrapped, _ := c.Conn().PgConn().Conn().(noCancelConn)
	tcp, ok := wrapped.Conn.(*net.TCPConn)
	if !ok {
		t.Skip("the test database connection is not plain TCP: socket option not verified")
	}
	raw, e := tcp.SyscallConn()
	if e != nil {
		t.Fatal(e)
	}
	var milliseconds int
	var optionError error
	if e = raw.Control(func(fd uintptr) {
		milliseconds, optionError = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, 18)
	}); e != nil || optionError != nil {
		t.Fatal(e, optionError)
	}
	if milliseconds != 20000 {
		t.Fatalf("TCP_USER_TIMEOUT of a pool connection: got %d ms want 20000 ms", milliseconds)
	}
}

// The network policy of a new pod can refuse its first connection for a short time.
func TestOpenRetriesRefusedFirstConnection(t *testing.T) {
	_, direct := database(t)
	through := func(t *testing.T) (string, string) {
		u, e := urlpkg.Parse(direct)
		if e != nil {
			t.Fatal(e)
		}
		reserved, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		address, target := reserved.Addr().String(), u.Host
		reserved.Close()
		u.Host = address
		return u.String(), target
	}
	t.Run("the listener starts after 500 ms", func(t *testing.T) {
		url, target := through(t)
		u, _ := urlpkg.Parse(url)
		started := make(chan *forwarder, 1)
		time.AfterFunc(500*time.Millisecond, func() {
			listener, e := net.Listen("tcp", u.Host)
			if e != nil {
				t.Error(e)
				started <- nil
				return
			}
			started <- forward(listener, target)
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		s, e := Open(ctx, url)
		if f := <-started; f != nil {
			defer f.close()
		}
		if e != nil {
			t.Fatalf("Open did not try again after a refused first connection: %v", e)
		}
		s.Close()
	})
	t.Run("no listener", func(t *testing.T) {
		url, _ := through(t)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		s, e := Open(ctx, url)
		if e == nil {
			s.Close()
		}
		if !errors.Is(e, syscall.ECONNREFUSED) || time.Since(start) > 2*time.Second {
			t.Fatalf("Open with no listener: got %v after %s, want a refusal at the deadline of the caller", e, time.Since(start).Round(time.Millisecond))
		}
	})
}

// pgx resolves the host before it starts the connect time, so the lookup needs the same bound.
// The resolver of this test sends each query to a UDP socket that gives no answer.
func TestOpenBoundsTheDNSLookup(t *testing.T) {
	silent, e := net.ListenPacket("udp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer silent.Close()
	original := net.DefaultResolver
	defer func() { net.DefaultResolver = original }()
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", silent.LocalAddr().String())
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	start := time.Now()
	s, e := openCapped(ctx, "postgres://user:password@rto-lookup-test.example:5432/database?sslmode=disable&connect_timeout=1", 1)
	if e == nil {
		s.Close()
	}
	if elapsed := time.Since(start).Round(time.Millisecond); e == nil || elapsed > 3*time.Second {
		t.Fatalf("open with a resolver that gives no answer and connect_timeout=1: got %v after %s, want an error after 1 s", e, elapsed)
	}
}
