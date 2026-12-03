package zhdata

// Client-side telemetry and lifecycle control.
//
// Until now the ONLY telemetry in this codebase was server-side: admin
// GET /v1/stats (server.go trafficCount). An app embedding the client could
// not answer "how many of my 16 tunnels are actually up", "how many bytes did
// this session burn", or "why did the tunnel drop — auth, line, or my own
// maintenance". On a phone that is not a nice-to-have: the UI has to show
// status, and the user has to be able to see which app ate their quota.
//
// Pause/Resume exist for the same mobile reason: iOS kills a suspended
// NetworkExtension's sockets without telling it, and an Android app in the
// background must not keep a 16-socket reconnect loop running. Without this, a
// phone coming back to the foreground waits out pingInterval(30s) and then
// idleTimeout(90s) before noticing the tunnels are dead — a ~90s black hole.

import (
	"errors"
	"time"
)

// ClientStats is a snapshot of one embedded client.
type ClientStats struct {
	SessionsLive      int       // tunnel slots with a live session right now
	SessionsTotal     int       // configured -conns (the denominator for "3/16 up")
	StreamsLive       int       // app streams currently open over the tunnel
	LanesInUse        int       // (stream,slot) lanes carrying bytes right now
	InflightUpBytes   int64     // payload bytes in flight, waiting for server ack
	BytesUp           int64     // payload bytes handed to a tunnel session (since start)
	BytesDown         int64     // payload bytes handed to app streams (since start)
	RetransmitFrames  int64     // frames re-sent on another lane: line loss, NOT counted in BytesUp twice
	SessionsUpTotal   int64     // sessions established since start (re-dials included)
	LastSessionLoss   time.Time // zero = none since start
	LastSessionCause  string    // why that session died
	TunnelServerAddrs []string  // the resolved server targets in use
	Suspended         bool      // Pause() is in effect: no tunnels, no redial
}

// SessionEvent reports a tunnel session transition. Cause is empty for Up.
//
// The callback runs on the session goroutine: keep it short and non-blocking
// (hand it to your UI thread, do not do I/O in it).
type SessionEvent struct {
	Slot  int    // tunnel slot index
	Gen   uint64 // session generation on that slot (increments per re-dial)
	Up    bool
	Cause string // down only: "goaway (taken over)", auth error, line error...
}

// errSuspended / errManualReconnect label closes we initiate, so sessionLoop
// and the event stream can tell maintenance from a real failure.
var (
	errSuspended       = errors.New("suspended (background)")
	errManualReconnect = errors.New("reconnect requested")
)

// noteSessionUp records an established session.
func (a *clientApp) noteSessionUp(slot int, gen uint64) {
	a.sessEstablished.Add(1)
	a.dialNoted.Store(false) // reached a session again: the next failure is news
	a.emitEvent(SessionEvent{Slot: slot, Gen: gen, Up: true})
}

// noteSessionDown records a session that stopped running. Planned closes
// (idle-pool refresh, our own Pause) are not incidents and stay silent; the
// recycle still shows up in Stats via SessionsUpTotal.
func (a *clientApp) noteSessionDown(slot int, err error) {
	if err == nil || errors.Is(err, errIdleRecycle) || errors.Is(err, errSuspended) {
		return
	}
	a.lastLossNano.Store(time.Now().UnixNano())
	cause := err.Error()
	a.lastLossCause.Store(cause)
	a.emitEvent(SessionEvent{Slot: slot, Cause: cause})
}

// noteDialFailure surfaces auth/line failures that never produced a session —
// the case an app MUST show (wrong UUID, device limit, server gone). It fires
// once per failure streak, not once per retry, so a slot retrying at 30s
// backoff does not flood the UI.
func (a *clientApp) noteDialFailure(slot int, err error) {
	if err == nil || a.suspended.Load() {
		return
	}
	if !a.dialNoted.CompareAndSwap(false, true) {
		return
	}
	cause := err.Error()
	a.lastLossNano.Store(time.Now().UnixNano())
	a.lastLossCause.Store(cause)
	a.emitEvent(SessionEvent{Slot: slot, Cause: cause})
}

func (a *clientApp) emitEvent(e SessionEvent) {
	fn := a.sessEvents.Load()
	if fn == nil {
		return
	}
	(*fn)(e)
}

// SetSessionEvents installs (or with nil, removes) the session event callback.
func (a *clientApp) SetSessionEvents(fn func(SessionEvent)) {
	if fn == nil {
		a.sessEvents.Store(nil)
		return
	}
	a.sessEvents.Store(&fn)
}

// Stats returns a snapshot of this client. Safe from any goroutine, cheap
// (one short mutex hold).
func (a *clientApp) Stats() ClientStats {
	st := ClientStats{
		SessionsTotal:     a.cfg.conns,
		BytesUp:           a.bytesUp.Load(),
		BytesDown:         a.bytesDown.Load(),
		RetransmitFrames:  a.retransFrames.Load(),
		SessionsUpTotal:   a.sessEstablished.Load(),
		Suspended:         a.suspended.Load(),
		TunnelServerAddrs: splitCSV(a.cfg.server),
	}
	if n := a.lastLossNano.Load(); n > 0 {
		st.LastSessionLoss = time.Unix(0, n)
		if s, ok := a.lastLossCause.Load().(string); ok {
			st.LastSessionCause = s
		}
	}
	a.mu.Lock()
	for _, cn := range a.conns {
		if cn.sess == nil {
			continue
		}
		st.SessionsLive++
		for _, s := range cn.members {
			if s.laneBytes[cn] > 0 {
				st.LanesInUse++
			}
		}
	}
	st.StreamsLive = len(a.streams)
	st.InflightUpBytes = a.inflightBytes
	a.mu.Unlock()
	return st
}

// closeSessions closes every live session with a cause and returns how many
// were closed. sessionLoop redials unless suspended.
func (a *clientApp) closeSessions(cause error) int {
	a.mu.Lock()
	n := 0
	for _, cn := range a.conns {
		if cn.sess != nil {
			cn.sess.closeWithCause(cause)
			n++
		}
	}
	a.mu.Unlock()
	return n
}

// Pause drops every tunnel and stops the client from redialing: for an app
// going to the background, or a VPN toggle that must not keep the radio busy.
// Streams already open keep their buffers but stop making progress; new
// DialContext calls wait for Resume (or time out on their ctx).
func (a *clientApp) Pause() int {
	if !a.suspended.CompareAndSwap(false, true) {
		return 0
	}
	return a.closeSessions(errSuspended)
}

// Resume clears Pause and brings the tunnels straight back. Call it on
// foreground: it is what avoids the ~90s dead window where the client waits
// out PING/idleTimeout to discover that iOS already killed its sockets.
func (a *clientApp) Resume() {
	if !a.suspended.CompareAndSwap(true, false) {
		return
	}
	// Sessions are already closed by Pause; sessionLoop polls the flag every
	// 500ms. Force the wait out for a snappy foreground resume.
	a.closeSessions(errManualReconnect)
}

// ReconnectAll redials every tunnel without pausing — the "my line changed"
// button (Wi-Fi to LTE roams a new IP, a NAT rebinding kills the old flows).
func (a *clientApp) ReconnectAll() int {
	return a.closeSessions(errManualReconnect)
}

// Suspended reports whether the client is held paused.
func (a *clientApp) Suspended() bool { return a.suspended.Load() }

// ---------------- the same surface on the embedded *Client handle ----------------
//
// gomobile note: these are the bindings an Android/iOS shell actually calls.
// gomobile bind cannot carry a func parameter across the boundary, so a mobile
// embedder uses SessionListener (an interface) instead of SetSessionEvents;
// both are provided.

// Stats snapshots this client for the app UI.
func (c *Client) Stats() ClientStats { return c.app.Stats() }

// SetSessionEvents installs a session up/down callback (see ClientStats.go).
func (c *Client) SetSessionEvents(fn func(SessionEvent)) { c.app.SetSessionEvents(fn) }

// SessionListener is the gomobile-friendly form of SetSessionEvents.
type SessionListener interface {
	OnSessionEvent(e SessionEvent)
}

// SetSessionListener installs a listener (nil removes it).
func (c *Client) SetSessionListener(l SessionListener) {
	if l == nil {
		c.app.SetSessionEvents(nil)
		return
	}
	c.app.SetSessionEvents(func(e SessionEvent) { l.OnSessionEvent(e) })
}

// Pause drops all tunnels and holds them closed (background).
func (c *Client) Pause() int { return c.app.Pause() }

// Resume brings the tunnels back immediately (foreground).
func (c *Client) Resume() { c.app.Resume() }

// ReconnectAll redials every tunnel (network changed).
func (c *Client) ReconnectAll() int { return c.app.ReconnectAll() }

// Suspended reports whether the client is held paused.
func (c *Client) Suspended() bool { return c.app.Suspended() }
