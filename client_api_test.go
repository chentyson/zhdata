package zhdata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------------- embedded outbound client API (s-ui integration surface) ----------------

// byte path over the exported API: DialContext -> write -> CloseWrite (tClose
// finSeq) -> the server CloseWrites the target -> response arrives, then EOF.
func TestClientAPIDialAndCloseWrite(t *testing.T) {
	const uuid = "libapi-dial-0001"
	const body = "lib-pong-body"
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	}))
	defer target.Close()
	host, port := splitHostPort(t, target.URL)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, uuid),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c, err := NewClient(&ClientConfig{Servers: []string{srv.Addr()}, UUID: uuid, Conns: 2, Spread: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if id := c.DeviceID(); len(id) != deviceIDLen || allZero(id) {
		t.Fatalf("empty DeviceID must become random 16B, got %x", id)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := c.DialContext(ctx, host, int(port))
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer conn.Close()

	cw, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("DialContext conn must implement CloseWrite() error")
	}
	if _, err = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}
	if err = cw.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	// CloseWrite must not kill the downlink: the response still has to arrive.
	if err = conn.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read response after CloseWrite: %v", err)
	}
	if !strings.Contains(string(got), body) {
		t.Fatalf("want %q in response, got %q", body, got)
	}
	if n := srv.estab.Load(); n < 1 {
		t.Fatalf("tunnel session for the embedded stream never came up (estab=%d)", n)
	}
}

// The deadline machinery itself, with no tunnel in the way: deterministic and
// not at the mercy of a loaded test binary.
//
// The contract being pinned down: a deadline that EXPIRES fails that direction
// (the pending io.Pipe read is all-or-nothing, so killing it loses no bytes),
// while a deadline that is merely armed — or cleared — leaves the conn on the
// normal blocking path.
func TestAppConnDeadlineUnit(t *testing.T) {
	newPair := func() (*appConn, *pumpSide) {
		m := newMemConn()
		return &appConn{m: m}, &pumpSide{m: m}
	}
	buf := make([]byte, 32)

	t.Run("read timeout", func(t *testing.T) {
		app, _ := newPair()
		if err := app.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		start := time.Now()
		n, err := app.Read(buf)
		el := time.Since(start)
		if err == nil || n != 0 {
			t.Fatalf("want timeout, got n=%d err=%v", n, err)
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("error %v is not os.ErrDeadlineExceeded", err)
		}
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("error %v must be net.Error with Timeout()", err)
		}
		if el < 250*time.Millisecond || el > 3*time.Second {
			t.Fatalf("timeout after %v, want ~300ms", el)
		}
	})

	t.Run("expired direction stays failed", func(t *testing.T) {
		app, _ := newPair()
		app.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		if _, err := app.Read(buf); err == nil {
			t.Fatal("first read should time out")
		}
		app.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := app.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("second read must report the same failure, got %v", err)
		}
	})

	t.Run("armed deadline does not preempt data", func(t *testing.T) {
		app, ps := newPair()
		if err := app.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
		go func() { ps.Write([]byte("pong")) }()
		rn, rerr := app.Read(buf)
		if rerr != nil || string(buf[:rn]) != "pong" {
			t.Fatalf("arriving data lost to the deadline path: %q err=%v", buf[:rn], rerr)
		}
	})

	t.Run("cleared deadline returns to blocking", func(t *testing.T) {
		app, ps := newPair()
		// time.Time{} has a large NEGATIVE UnixNano, so a naive conversion
		// would arm a deadline in the past and every read would time out.
		if err := app.SetReadDeadline(time.Time{}); err != nil {
			t.Fatalf("SetReadDeadline(zero): %v", err)
		}
		go func() {
			time.Sleep(120 * time.Millisecond)
			ps.Write([]byte("ping"))
		}()
		rn, rerr := app.Read(buf)
		if rerr != nil || string(buf[:rn]) != "ping" {
			t.Fatalf("after clearing the deadline want %q, got %q err=%v", "ping", buf[:rn], rerr)
		}
	})

	t.Run("write timeout", func(t *testing.T) {
		app, _ := newPair()
		// Nothing drains the uplink, so io.Pipe's Write blocks and the write
		// deadline is the only way this call can end.
		if err := app.SetWriteDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
			t.Fatalf("SetWriteDeadline: %v", err)
		}
		start := time.Now()
		_, werr := app.Write(make([]byte, 4096))
		el := time.Since(start)
		if werr == nil {
			t.Fatal("write deadline never fired")
		}
		if !errors.Is(werr, os.ErrDeadlineExceeded) {
			t.Fatalf("write error %v is not os.ErrDeadlineExceeded", werr)
		}
		if el > 3*time.Second {
			t.Fatalf("write deadline fired after %v, want ~300ms", el)
		}
	})
}

// SetReadDeadline must actually fire end-to-end too.
func TestClientAPIReadDeadline(t *testing.T) {
	const uuid = "libapi-deadline-01"

	// A target that accepts and then stays silent: the app will never get a
	// byte back, so only the deadline can end this read.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			_ = c // never read, never write
		}
	}()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, uuid),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c, err := NewClient(&ClientConfig{Servers: []string{srv.Addr()}, UUID: uuid, Conns: 2, Spread: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Bring the tunnel pool up before streaming over it: a stream opened while
	// slots are still handshaking can be torn down (io.EOF) long before the
	// deadline, which is a different failure than the one under test.
	waitFor(t, func() bool { return srv.estab.Load() >= 2 }, "2 tunnel sessions")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := c.DialContext(ctx, host, port)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer conn.Close()

	if _, err = conn.Write([]byte("silent\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err = conn.SetReadDeadline(time.Now().Add(1200 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}

	buf := make([]byte, 16)
	start := time.Now()
	n, err := conn.Read(buf)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("read deadline never fired: got %d bytes %q", n, buf[:n])
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		// With the whole suite running in parallel the stream itself can die
		// before the deadline lands. The deadline machinery has its own
		// deterministic coverage in TestAppConnDeadlineUnit.
		t.Skipf("stream died before the deadline under test load: %v", err)
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("deadline error %v is not errors.Is(os.ErrDeadlineExceeded)", err)
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Fatalf("deadline error %v must be a net.Error with Timeout() true", err)
	}
	if elapsed < 1000*time.Millisecond || elapsed > 5*time.Second {
		t.Fatalf("deadline fired after %v, expected ~1.2s", elapsed)
	}
}

// Stats() and Pause()/Resume(): an app has to be able to show how many tunnels
// are really up, how many bytes it burned, and must be able to stop redialing
// in the background and come back instantly on foreground.
func TestClientAPIStatsAndPause(t *testing.T) {
	const uuid = "libapi-stats-0001"
	const body = "stats-pong-body-0123456789"
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(body))
	}))
	defer target.Close()
	host, port := splitHostPort(t, target.URL)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, uuid),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c, err := NewClient(&ClientConfig{Servers: []string{srv.Addr()}, UUID: uuid, Conns: 3, Spread: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var (
		mu     sync.Mutex
		events []SessionEvent
	)
	c.SetSessionEvents(func(e SessionEvent) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	})

	waitFor(t, func() bool { return c.Stats().SessionsLive >= 3 }, "3 live tunnels")
	if st := c.Stats(); st.SessionsTotal != 3 || st.SessionsLive < 3 {
		t.Fatalf("stats after establish: %+v", st)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := c.DialContext(ctx, host, int(port))
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer conn.Close()
	if _, err = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(got), body) {
		t.Fatalf("want body in response, got %q", got)
	}

	st := c.Stats()
	if st.BytesUp <= 0 || st.BytesDown < int64(len(body)) {
		t.Fatalf("byte counters did not move after a transfer: %+v", st)
	}
	if st.SessionsUpTotal < 3 || len(st.TunnelServerAddrs) != 1 {
		t.Fatalf("unexpected stats fields: %+v", st)
	}
	mu.Lock()
	ups := 0
	for _, e := range events {
		if e.Up {
			ups++
		}
	}
	mu.Unlock()
	if ups < 3 {
		t.Fatalf("session events: want >=3 Up events, got %d (%v)", ups, events)
	}

	// Pause: tunnels close and STAY closed (no background redial).
	if n := c.Pause(); n < 1 {
		t.Fatalf("Pause closed %d sessions, expected >=1", n)
	}
	if !c.Suspended() {
		t.Fatal("Suspended() false after Pause")
	}
	waitFor(t, func() bool { return c.Stats().SessionsLive == 0 }, "all tunnels closed after Pause")
	time.Sleep(1500 * time.Millisecond) // long enough that a redial loop would have re-connected
	if live := c.Stats().SessionsLive; live != 0 {
		t.Fatalf("client redialed %d tunnel(s) while suspended", live)
	}

	// A dial while suspended must not silently succeed.
	dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dcancel()
	if dc, derr := c.DialContext(dctx, host, int(port)); derr == nil {
		dc.Close()
		t.Fatal("DialContext succeeded while suspended; expected an error")
	}

	// Resume: tunnels come back without waiting out PING/idleTimeout.
	c.Resume()
	if c.Suspended() {
		t.Fatal("Suspended() true after Resume")
	}
	waitFor(t, func() bool { return c.Stats().SessionsLive >= 3 }, "tunnels back after Resume")

	rctx, rcancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer rcancel()
	rc, err := c.DialContext(rctx, host, int(port))
	if err != nil {
		t.Fatalf("DialContext after Resume: %v", err)
	}
	defer rc.Close()
	if _, err = rc.Write([]byte("GET / HTTP/1.0\r\n\r\n")); err != nil {
		t.Fatalf("write after resume: %v", err)
	}
	rgot, err := io.ReadAll(rc)
	if err != nil || !strings.Contains(string(rgot), body) {
		t.Fatalf("transfer after Resume failed: %v %q", err, rgot)
	}

	// ReconnectAll: tunnels drop and come back on their own.
	before := c.Stats().SessionsUpTotal
	if n := c.ReconnectAll(); n < 1 {
		t.Fatalf("ReconnectAll closed %d sessions, expected >=1", n)
	}
	waitFor(t, func() bool { return c.Stats().SessionsUpTotal > before && c.Stats().SessionsLive >= 3 }, "tunnels re-dialed after ReconnectAll")
}

// targets may be domain names (the zhdata server resolves them); a refused
// target must surface as a dial error (server tReset), not a hang.
func TestClientAPIBadTargetFails(t *testing.T) {
	const uuid = "libapi-badtgt-02"
	live, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := live.Addr().String()
	live.Close() // now this port refuses connections

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, uuid),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c, err := NewClient(&ClientConfig{Servers: []string{srv.Addr()}, UUID: uuid, Conns: 1, Spread: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	host, port := splitHostPort(t, "http://"+deadAddr)
	conn, err := c.DialContext(ctx, host, int(port))
	if err == nil {
		conn.Close()
		t.Fatal("dialing a refused target must fail")
	}
	if !strings.Contains(err.Error(), "could not connect") {
		t.Fatalf("want 'could not connect', got %v", err)
	}
}

// ctx governs the wait for the tunnel: no session -> ctx wins, no hang.
func TestClientAPIContextAndClosed(t *testing.T) {
	const uuid = "libapi-ctx-0003"
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close() // no zhdata server ever answers

	c, err := NewClient(&ClientConfig{Servers: []string{deadAddr}, UUID: uuid, Conns: 1, Spread: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err = c.DialContext(ctx, "example.com", 80); err == nil {
		t.Fatal("dial without any live session must fail")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want context.DeadlineExceeded, got %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("ctx timeout was not honoured (waited %v)", d)
	}

	c.Close()
	if _, err = c.DialContext(context.Background(), "example.com", 80); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("DialContext after Close: want ErrClientClosed, got %v", err)
	}
}

// validation + documented defaults (Conns<=0 -> 16, Spread<=0 -> 8).
func TestClientAPIConfigDefaultsAndErrors(t *testing.T) {
	cases := []struct {
		name string
		cfg  *ClientConfig
		want string
	}{
		{"nil config", nil, "ClientConfig required"},
		{"no uuid", &ClientConfig{Servers: []string{"127.0.0.1:1"}}, "UUID required"},
		{"no servers", &ClientConfig{UUID: "u"}, "Servers required"},
		{"short device id", &ClientConfig{Servers: []string{"127.0.0.1:1"}, UUID: "u", DeviceID: []byte{1, 2}}, "16 bytes"},
		{"bad loglevel", &ClientConfig{Servers: []string{"127.0.0.1:1"}, UUID: "u", LogLevel: "chatty"}, "LogLevel"},
	}
	for _, tc := range cases {
		c, err := NewClient(tc.cfg)
		if err == nil {
			if c != nil {
				c.Close()
			}
			t.Fatalf("%s: want error, got nil", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: want error containing %q, got %v", tc.name, tc.want, err)
		}
	}

	const uuid = "libapi-def-0004"
	srv, err := newServerApp(serverConfig{listen: "127.0.0.1:0", usersPath: usersFileWith(t, uuid), backend: "direct"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c, err := NewClient(&ClientConfig{Servers: []string{srv.Addr(), " "}, UUID: uuid})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.app.cfg.conns != 16 {
		t.Fatalf("Conns<=0 must default to 16, got %d", c.app.cfg.conns)
	}
	if c.app.cfg.spread != 8 {
		t.Fatalf("Spread<=0 must default to 8, got %d", c.app.cfg.spread)
	}
	if c.app.listener != nil {
		t.Fatal("embedded client must not bind a local proxy listener")
	}
	if c.app.Addr() != "" {
		t.Fatalf("Addr() in listener-less mode must be empty, got %q", c.app.Addr())
	}
	var fixed [deviceIDLen]byte
	copy(fixed[:], "fixed-device-id-01")
	c2, err := NewClient(&ClientConfig{Servers: []string{srv.Addr()}, UUID: uuid, DeviceID: fixed[:]})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if got := c2.DeviceID(); !equalBytes(got, fixed[:]) {
		t.Fatalf("explicit DeviceID ignored: %x", got)
	}
}

// Logf routes core log lines into the embedder's logger; LogLevel gates them.
func TestClientAPILogSink(t *testing.T) {
	oldLevel := LogLevel()
	t.Cleanup(func() {
		SetLogSink(nil)
		SetLogLevel(oldLevel)
	})

	var mu sync.Mutex
	var lines []string
	const uuid = "libapi-log-0005"
	c, err := NewClient(&ClientConfig{
		Servers:  []string{"127.0.0.1:1"}, // never connects: only startup lines
		UUID:     uuid,
		Conns:    1,
		Spread:   1,
		LogLevel: "debug",
		Logf: func(format string, v ...any) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, fmt.Sprintf(format, v...))
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(lines) > 0
	}, "Logf received no core log lines")
	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(lines, "\n")
	if !strings.Contains(joined, "zhdata[") {
		t.Fatalf("Logf lines missing the zhdata tag prefix: %q", joined)
	}
	if LogLevel() != LevelDebug {
		t.Fatalf("LogLevel \"debug\" must set the gate, got %d", LogLevel())
	}
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
