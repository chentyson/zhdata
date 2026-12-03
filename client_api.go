package zhdata

// Embedded outbound client (v0.15.2): the API the s-ui panel uses to route a
// single application connection through the zhdata tunnel without running a
// local SOCKS/HTTP proxy. It reuses the whole client stack (multi-session
// slots, in-stream spread, per-frame retransmission, tAck credit windows,
// zhv5 bucketing) — only the local end of the stream is an in-memory conn
// instead of a proxy socket.
//
//	Client, _ := zhdata.NewClient(&zhdata.ClientConfig{Servers: []string{...}, UUID: "..."})
//	conn, err := Client.DialContext(ctx, "example.com", 443)
//	// conn is a net.Conn; it also implements CloseWrite() error (half-close,
//	// carried to the server as tClose with finSeq).
//
// Because streams ride the long-lived tunnel sessions, a DialContext during a
// reconnect simply waits for the slot to come back (bounded by ctx).

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ClientConfig configures an embedded zhdata outbound.
//
// The zero value is the desktop profile (Conns 16 / Spread 8 / 16 MB socket
// buffers / idle recycling on). On a phone that set is the wrong one — see
// MobileClientConfig for the starting point actually meant for cellular.
type ClientConfig struct {
	Servers  []string             // zhdata server host:port list (multi-port = slots)
	UUID     string               // user uuid (keysource side must know it)
	Conns    int                  // parallel tunnel sessions; <=0 -> 16
	Spread   int                  // max lanes one bulk stream may fan across; <=0 -> 8
	DLPool   int                  // split pools: last N sessions are download-only homes; 0 = SHARED (note: the CLI default is -1 = auto half-split, so an embedder wanting the desktop split must pass -1 explicitly)
	SlotBase int                  // first slot index (run several outbounds without takeover conflicts)
	Train    int                  // seconds between idle training frames; 0 = off
	Migrate  int                  // stalled-lane whole-backlog migration; 0 = off. Off is also the right answer on cellular: RTT jitter trips the 600ms stall detector and re-injecting a up-to-6MB backlog doubles billed upload.
	DeviceID []byte               // 16-byte device id; empty -> random per process
	LogLevel string               // none|error|warning|info|debug ("" = keep current)
	Logf     func(string, ...any) // optional sink for core log lines (printf-style)

	// Mobile/embedder knobs; zero = the desktop behaviour above.
	SocketBuffer   int        // per-direction socket buffer per session; <=0 = 16 MB. 16 MB x 2 x 16 slots is a 0.5 GB promise a phone kernel truncates anyway — pass 2-4 MB.
	IdleRecycleSec int        // idle-session re-dial age; 0 = desktop 25s/10s, >0 = that age for every pool, <0 = recycling off (recommended on cellular)
	Resolver       ResolverFn // resolve the TUNNEL SERVER host through the platform stub resolver; nil = built-in UDP :53 fallback (loops inside a protected tunnel)
	Debug          int        // DebugFrames|DebugFlow|DebugBucket; the ZHD_* env vars are unreachable from a mobile process
}

// MobileClientConfig returns a ClientConfig with the parameter set that makes
// sense on a phone, so an app does not have to rediscover which desktop
// tunings are actively harmful on cellular:
//
//	Conns 8 / Spread 4 / DLPool -1 (auto half-split) — a base station and its
//	        NAT carry far fewer concurrent flows than a fixed line; -conns 32
//	        was already the safe ceiling on a home line, and 64 got 24/64
//	        sessions killed in one burst (开发方案 §64-槽生产回滚).
//	Train 0, Migrate 0     — padding frames and backlog re-injection are
//	        billed bytes for a shaping effect cellular does not have.
//	IdleRecycleSec -1      — the 25s/10s re-dial loop exists to defeat a
//	        fixed-line ISP's per-flow decay; on a phone it is ~7 TCP
//	        handshakes a minute of pure radio wake-up.
//	SocketBuffer 4 MB      — kernel-clamped on Android regardless; iOS
//	        re-tunes socket buffers itself.
func MobileClientConfig(servers []string, uuid string) *ClientConfig {
	return &ClientConfig{
		Servers:        servers,
		UUID:           uuid,
		Conns:          8,
		Spread:         4,
		DLPool:         -1,
		Train:          0,
		Migrate:        0,
		SocketBuffer:   4 << 20,
		IdleRecycleSec: -1,
	}
}

// Client is an embedded zhdata outbound: one set of tunnel sessions shared by
// every DialContext connection.
type Client struct {
	app *clientApp
}

// ErrClientClosed is returned by DialContext after Close.
var ErrClientClosed = errors.New("zhdata: client closed")

// NewClient starts the tunnel sessions (they reconnect on their own forever)
// and returns the outbound handle.
func NewClient(cfg *ClientConfig) (*Client, error) {
	if cfg == nil {
		return nil, errors.New("zhdata: ClientConfig required")
	}
	if strings.TrimSpace(cfg.UUID) == "" {
		return nil, errors.New("zhdata: ClientConfig.UUID required")
	}
	servers := make([]string, 0, len(cfg.Servers))
	for _, s := range cfg.Servers {
		if s = strings.TrimSpace(s); s != "" {
			servers = append(servers, s)
		}
	}
	if len(servers) == 0 {
		return nil, errors.New("zhdata: ClientConfig.Servers required")
	}
	if lvl := strings.TrimSpace(cfg.LogLevel); lvl != "" {
		n, ok := parseLogLevel(lvl)
		if !ok {
			return nil, errors.New("zhdata: unknown ClientConfig.LogLevel " + lvl)
		}
		SetLogLevel(n)
	}
	if cfg.Logf != nil {
		fn := cfg.Logf
		SetLogSink(func(level int, tag, msg string) {
			fn("zhdata[%s/%s] %s", tag, lvlName[level], msg)
		})
	}
	conns, spread := cfg.Conns, cfg.Spread
	if conns <= 0 {
		conns = 16 // embedded default: enough slots for spread + takeover headroom
	}
	if spread <= 0 {
		spread = 8
	}
	if cfg.Debug != 0 {
		SetDebug(cfg.Debug) // the ZHD_* env vars cannot reach a mobile process
	}
	o := &ClientOptions{
		Listen:         "", // no local proxy listener: streams come from DialContext
		Server:         strings.Join(servers, ","),
		UUID:           cfg.UUID,
		Conns:          conns,
		Spread:         spread,
		DLConns:        cfg.DLPool,
		SlotBase:       cfg.SlotBase,
		Train:          cfg.Train,
		Migrate:        cfg.Migrate, // was silently dropped before: an embedder could not turn lane migration off
		SocketBuffer:   cfg.SocketBuffer,
		IdleRecycleSec: cfg.IdleRecycleSec,
		Resolver:       cfg.Resolver,
	}
	if len(cfg.DeviceID) > 0 {
		if len(cfg.DeviceID) != deviceIDLen {
			return nil, errors.New("zhdata: ClientConfig.DeviceID must be 16 bytes")
		}
		o.DeviceID = hex.EncodeToString(cfg.DeviceID)
	}
	app, err := NewClientApp(o)
	if err != nil {
		return nil, err
	}
	return &Client{app: app}, nil
}

// Close tears down the tunnel sessions and every DialContext connection on them.
func (c *Client) Close() {
	if c != nil && c.app != nil {
		c.app.Close()
	}
}

// DeviceID reports the 16-byte device id this outbound authenticates with.
func (c *Client) DeviceID() []byte {
	if c == nil || c.app == nil {
		return nil
	}
	id := c.app.deviceID
	return id[:]
}

// DialContext opens one application connection through the tunnel. The target
// is resolved and dialed by the zhdata *server* (the tunnel terminations), so
// `host` may be a domain name. The returned conn is in-memory: it carries the
// app stream over the tunnel and implements CloseWrite() error.
func (c *Client) DialContext(ctx context.Context, host string, port int) (net.Conn, error) {
	if c == nil || c.app == nil {
		return nil, ErrClientClosed
	}
	a := c.app
	if a.stopped.Load() {
		return nil, ErrClientClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if port < 1 || port > 65535 {
		return nil, errors.New("zhdata: bad port " + strconv.Itoa(port))
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return nil, errors.New("zhdata: empty host")
	}
	atyp, addr := targetAtyp(host)

	mc := newMemConn()
	s := &cStream{
		app:    a,
		id:     atomic.AddUint32(&a.streamID, 1),
		local:  &pumpSide{m: mc},
		atyp:   atyp,
		addr:   addr,
		port:   uint16(port),
		rq:     make(chan []byte, 64),
		done:   make(chan struct{}),
		noPump: true, // no local proxy protocol to sniff: bytes go straight to lanes
	}
	mc.stream = s

	a.mu.Lock()
	a.streams[s.id] = s
	s.sid = a.allocSidLocked()
	home := a.pickConnLocked()
	s.home = home
	s.conns = []*cConn{home}
	home.members[s.id] = s
	s.ensureLaneLocked(home)
	if s.sid != 0 && home.sess != nil {
		home.openStreamLocked(s)
	}
	a.mu.Unlock()

	if s.sid == 0 { // sid space exhausted (pathological: 65k live streams)
		s.teardown()
		return nil, errors.New("zhdata: stream id space exhausted")
	}

	go s.pumpUp()
	go s.pumpDown()

	// Wait until the server confirms the target is connected (tOpenAck). A
	// tReset (target refused / stream reclaimed), a dead session, or ctx
	// cancellation ends the dial with an error.
	for {
		a.mu.Lock()
		acked := s.openAcked
		a.mu.Unlock()
		if acked {
			return &appConn{m: mc}, nil
		}
		select {
		case <-s.done:
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			a.mu.Lock()
			reset := s.reset
			a.mu.Unlock()
			if reset {
				return nil, errors.New("zhdata: server could not connect to " + net.JoinHostPort(host, strconv.Itoa(port)))
			}
			return nil, errors.New("zhdata: tunnel closed while connecting to " + net.JoinHostPort(host, strconv.Itoa(port)))
		case <-ctx.Done():
			s.teardown()
			return nil, ctx.Err()
		case <-a.stopCh:
			return nil, ErrClientClosed
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// targetAtyp maps a host to the tunnel address type (the server resolves
// domains, so no client-side DNS is needed).
func targetAtyp(host string) (byte, []byte) {
	if ip := net.ParseIP(host); ip != nil {
		if v4 := ip.To4(); v4 != nil {
			return atypIPv4, v4
		}
		return atypIPv6, ip.To16()
	}
	return atypDomain, []byte(host)
}

// ---------------- in-memory conn (the local end of an embedded stream) ----------------

// memConn is the in-memory full-duplex pair behind an embedded stream, built
// from two unbuffered io.Pipes (same backpressure shape as a local TCP socket:
// an application write blocks until the stream's upload pump takes the bytes).
//
// Two opposite views sit on it, exactly like the two ends of a socket:
//
//	pumpSide (cStream.local): Read drains what the app wrote, Write feeds
//	                          what the app will read
//	appConn  (what DialContext returns): Read gets the tunnel downlink,
//	                          Write sends the tunnel uplink
//
// CloseWrite on appConn closes the app's send side: pumpUp then sees EOF and
// sends tClose with finSeq (the half-close the server forwards as CloseWrite
// to the target), while the downlink keeps flowing. CloseWrite on pumpSide is
// the mirror (the server sent tClose): the application's reader sees EOF while
// its own write side stays open.
type memConn struct {
	toAppR   *io.PipeReader // app Read
	toAppW   *io.PipeWriter // pumpDown -> app
	fromAppR *io.PipeReader // pumpUp <- app
	fromAppW *io.PipeWriter // app Write

	closeOnce sync.Once
	stream    *cStream // set by DialContext: Close() also tears the stream down

	// appConn deadlines as unixnano, 0 = no deadline. Only the app-facing
	// half uses them; the pump half relies on blocking io.Pipe semantics (see
	// the SetDeadline block below for why).
	rdDeadline atomic.Int64
	wdDeadline atomic.Int64
	rdFailed   atomic.Pointer[deadlineError] // set once a direction's deadline expires
	wdFailed   atomic.Pointer[deadlineError]
}

// setDeadlines stores both directions (0 = clear). Zero times mean "no
// deadline" and keep Read/Write on the allocation-free io.Pipe fast path —
// note time.Time{}.UnixNano() is a large NEGATIVE number, not 0, so the
// zero check has to happen before conversion.
func (m *memConn) setDeadlines(readAt, writeAt time.Time) {
	m.rdDeadline.Store(unixOrZero(readAt))
	m.wdDeadline.Store(unixOrZero(writeAt))
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

func newMemConn() *memConn {
	toAppR, toAppW := io.Pipe()
	fromAppR, fromAppW := io.Pipe()
	return &memConn{toAppR: toAppR, toAppW: toAppW, fromAppR: fromAppR, fromAppW: fromAppW}
}

// closeAll ends both directions. It deliberately does NOT tear the stream
// down: cStream.teardown closes this conn, and sync.Once is not reentrant, so
// calling back into teardown from here would deadlock (the app-side Close
// calls teardown itself, after closeAll).
func (m *memConn) closeAll() {
	m.closeOnce.Do(func() {
		m.fromAppW.Close() // pumpUp read side -> io.EOF -> tClose(finSeq)
		m.fromAppR.CloseWithError(net.ErrClosed)
		m.toAppW.CloseWithError(net.ErrClosed)
		m.toAppR.CloseWithError(net.ErrClosed)
	})
}

// appConn is the handle the embedder gets from DialContext.
type appConn struct{ m *memConn }

// CloseWrite half-closes app->tunnel (tClose with finSeq on the wire).
func (a *appConn) CloseWrite() error {
	a.m.fromAppW.Close()
	return nil
}

// Close ends the stream: half-close the uplink, fail the downlink, and
// release the stream (which closes this conn's pump side too).
func (a *appConn) Close() error {
	a.m.closeAll()
	if a.m.stream != nil {
		a.m.stream.teardown()
	}
	return nil
}

// Deadlines are REAL on appConn and deliberately no-ops on pumpSide.
//
// appConn is the embedder's handle, and a caller like a sing-box outbound
// treats SetReadDeadline as load-bearing: with the old stub (`return nil`) its
// "give up after N seconds" never fired and the caller just hung. The
// in-memory conn is built on io.Pipe, which has no interruptible read, so a
// deadline is enforced by failing that pipe direction with a timeout error
// when the timer fires: io.Pipe's Read is all-or-nothing, so killing it loses
// no bytes, and the blocked goroutine is released rather than leaked.
// A direction that expires stays failed (the caller is giving up on the
// connection anyway) — and the error satisfies net.Error.Timeout() and
// errors.Is(err, os.ErrDeadlineExceeded).
//
// pumpSide keeps the no-ops on purpose: pumpUp calls s.local.SetReadDeadline
// (2 min) on the assumption it is advisory, and making that real would abort
// every app connection that merely sits idle for two minutes (a websocket
// ping-pong session would die).

func (a *appConn) Read(p []byte) (int, error) {
	d := a.m.rdDeadline.Load()
	if d == 0 {
		return a.m.toAppR.Read(p)
	}
	if e := a.m.rdFailed.Load(); e != nil {
		return 0, e
	}
	return pipeReadDeadline(a.m.toAppR, p, time.Unix(0, d), "read", &a.m.rdFailed)
}

func (a *appConn) Write(p []byte) (int, error) {
	d := a.m.wdDeadline.Load()
	if d == 0 {
		return a.m.fromAppW.Write(p)
	}
	if e := a.m.wdFailed.Load(); e != nil {
		return 0, e
	}
	return pipeWriteDeadline(a.m.fromAppW, p, time.Unix(0, d), "write", &a.m.wdFailed)
}

// pipeReadDeadline reads until d. On expiry the pipe is failed with a timeout
// error, which both unblocks the pending read (no bytes were consumed) and
// marks the direction, so later reads report the same timeout instead of
// io.Pipe's generic io.ErrClosedPipe.
func pipeReadDeadline(r *io.PipeReader, p []byte, d time.Time, op string, slot *atomic.Pointer[deadlineError]) (int, error) {
	type res struct {
		n   int
		err error
	}
	ch := make(chan res, 1)
	go func() {
		n, err := r.Read(p)
		ch <- res{n, err}
	}()
	t := time.NewTimer(time.Until(d))
	defer t.Stop()
	select {
	case v := <-ch:
		return v.n, v.err
	case <-t.C:
		// The read may have completed at the same instant: take the bytes
		// rather than throw them away.
		select {
		case v := <-ch:
			return v.n, v.err
		default:
		}
		err := &deadlineError{op: op}
		slot.Store(err)
		r.CloseWithError(err)
		return 0, err
	}
}

func pipeWriteDeadline(w *io.PipeWriter, p []byte, d time.Time, op string, slot *atomic.Pointer[deadlineError]) (int, error) {
	type res struct {
		n   int
		err error
	}
	ch := make(chan res, 1)
	go func() {
		n, err := w.Write(p)
		ch <- res{n, err}
	}()
	t := time.NewTimer(time.Until(d))
	defer t.Stop()
	select {
	case v := <-ch:
		return v.n, v.err
	case <-t.C:
		select {
		case v := <-ch:
			return v.n, v.err
		default:
		}
		err := &deadlineError{op: op}
		slot.Store(err)
		w.CloseWithError(err) // unblocks Write; pumpUp sees a failed uplink
		return 0, err
	}
}

// deadlineError is an in-memory conn deadline: net.Error (so Timeout()-aware
// callers react correctly) and errors.Is-compatible with os.ErrDeadlineExceeded.
type deadlineError struct{ op string }

func (e *deadlineError) Error() string   { return "zhdata: " + e.op + " deadline exceeded" }
func (e *deadlineError) Timeout() bool   { return true }
func (e *deadlineError) Temporary() bool { return true }
func (e *deadlineError) Is(target error) bool {
	return target == os.ErrDeadlineExceeded
}

// SetDeadline arms both directions. A zero time clears them (back to the
// allocation-free blocking fast path).
func (a *appConn) SetDeadline(t time.Time) error {
	a.m.setDeadlines(t, t)
	return nil
}

func (a *appConn) SetReadDeadline(t time.Time) error {
	a.m.setDeadlines(t, time.Unix(0, a.m.wdDeadline.Load()))
	return nil
}

func (a *appConn) SetWriteDeadline(t time.Time) error {
	a.m.setDeadlines(time.Unix(0, a.m.rdDeadline.Load()), t)
	return nil
}
func (a *appConn) LocalAddr() net.Addr { return tunnelAddr{} }
func (a *appConn) RemoteAddr() net.Addr { return tunnelAddr{} }

// pumpSide is the local end the stream pumps use (cStream.local).
type pumpSide struct{ m *memConn }

func (ps *pumpSide) Read(buf []byte) (int, error)  { return ps.m.fromAppR.Read(buf) }
func (ps *pumpSide) Write(buf []byte) (int, error) { return ps.m.toAppW.Write(buf) }

// CloseWrite ends the delivery direction (the server's tClose): the app's
// reader sees io.EOF, its own send side stays open.
func (ps *pumpSide) CloseWrite() error {
	ps.m.toAppW.Close()
	return nil
}

func (ps *pumpSide) Close() error { ps.m.closeAll(); return nil }

func (ps *pumpSide) SetDeadline(time.Time) error      { return nil }
func (ps *pumpSide) SetReadDeadline(time.Time) error  { return nil }
func (ps *pumpSide) SetWriteDeadline(time.Time) error { return nil }
func (ps *pumpSide) LocalAddr() net.Addr              { return tunnelAddr{} }
func (ps *pumpSide) RemoteAddr() net.Addr             { return tunnelAddr{} }

// tunnelAddr is the placeholder address pair of an in-memory stream.
type tunnelAddr struct{}

func (tunnelAddr) Network() string { return "zhdata" }
func (tunnelAddr) String() string  { return "zhdata:memory" }

var (
	_ net.Conn = (*appConn)(nil)
	_ net.Conn = (*pumpSide)(nil)
)
