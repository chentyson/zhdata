package zhdata

// Public API surface for embedding zhdata (s-ui panel outbound, the CLI,
// tests). The command in ./cmd/zhdata is a thin wrapper over these symbols:
// flags/JSON config resolution stays in the command, protocol behaviour
// lives here.

import (
	"context"
	"encoding/hex"
	"sync/atomic"
)

// Version is the core version. `zhdata -version` prints "zhdata <Version>"
// and GET /v1/version reports the same string; both stay parseable by
// zhenhanvn's `v?(?<version>\d+\.\d+\.\d+)`.
//
// v0.15.10 adds downlink fan-out: `spread` now also caps how many sessions one
// bulk DOWNLOAD spreads across. The server proposes lanes once a stream's
// downlink passes -dlfan-min-bytes (tDlFan/tDlFanAck handshake, seq-tagged
// tDataS frames, replay ring + tDlHole/tDlAck recovery); the client reports its
// budget via tCaps on every session. Old peers degrade to single-lane (unknown
// frame types are ignored), so the protocol stays backward compatible.
//
// v0.15.6 adds per-uuid bandwidth caps (bwlimit.go): one token bucket per user
// per direction, shared by every session and stream that user owns (the client
// runs -conns 32, so a per-session cap would be 32x the intent). The caps travel
// with the user -- admin PUT /v1/users "up_kbps"/"down_kbps"/"speed_limit_kbps",
// users JSON max-style fields, or kbit/s policy columns in an s-ui style sqlite
// source -- and GET /v1/stats reports what is in force. Relay pipes are metered
// the same way. Tunnel protocol unchanged (magic zhv7); the admin contract grew
// additive fields only, so an older panel simply leaves users uncapped.
//
// v0.15.5 is log/behaviour only (protocol unchanged, magic zhv7): a session we
// closed ourselves now reports WHY (idle recycle / stopping / local write err /
// ctrl queue jam) instead of Go's bare "use of closed network connection", so
// the idle-pool refresh no longer prints "session ended ... (retry in 1s)" every
// 5s while nothing is running; genuine session deaths are logged at warning;
// the idle recycle prefers streamless slots (v0.11.9 stream-loss vs v0.12.4
// stale-bucket balance).
const Version = "0.15.10"

// Reserved in-tunnel account query defaults (v0.15.4; -query-host/-query-url,
// see zhdata-核心接口文档.md §3.8). The CLI uses these as flag defaults; the
// query handler lives in query.go.
const (
	DefaultQueryHost = "query.zhdata"
	DefaultQueryURL  = "http://127.0.0.1:62444/62444/query?key=%s"
)

// Log level tokens for SetLogLevel — same gate as the CLI -loglevel flag.
const (
	LevelNone  = lvlNone
	LevelError = lvlError
	LevelWarn  = lvlWarn
	LevelInfo  = lvlInfo
	LevelDebug = lvlDebug
)

// SetLogLevel sets the package-wide log gate (LevelNone silences everything).
// Embedders that want their own logging call SetLogSink instead of touching
// std log output.
func SetLogLevel(level int) { logLevel = level }

// LogLevel reports the current log gate.
func LogLevel() int { return logLevel }

// LogLevelName is the human name of the current gate ("none" when silent).
func LogLevelName() string {
	if logLevel == lvlNone || logLevel < 0 || logLevel >= len(lvlName) {
		return "none"
	}
	return lvlName[logLevel]
}

// ParseLogLevel accepts none|error|warning|warn|info|debug (case-insensitive).
func ParseLogLevel(s string) (int, bool) { return parseLogLevel(s) }

// SetLogSink routes every package log line to fn (level token, tag, formatted
// message) instead of std log. Pass nil to restore stdout logging. The gate in
// SetLogLevel still applies. Process-wide: one embedder, one sink.
func SetLogSink(fn func(level int, tag, msg string)) {
	if fn == nil {
		logSink.Store(nil)
		return
	}
	logSink.Store(&fn)
}

// LogErr/LogWarn/LogInfo/LogDbg write one line at the given level (used by the
// CLI for its own startup messages so they share tag/level formatting).
func LogErr(tag, format string, v ...any)  { logAt(lvlError, tag, format, v...) }
func LogWarn(tag, format string, v ...any) { logAt(lvlWarn, tag, format, v...) }
func LogInfo(tag, format string, v ...any) { logAt(lvlInfo, tag, format, v...) }
func LogDbg(tag, format string, v ...any)  { logAt(lvlDebug, tag, format, v...) }

var logSink atomic.Pointer[func(level int, tag, msg string)]

// ---------------- server ----------------
//
// ServerOptions / Server / NewServer are declared in api_server.go
// (`//go:build !mobile`): the server half pulls in serverApp, and serverApp
// pulls in keysource.go's sqlite driver. A mobile build has no server, so it
// must not see these symbols at all.

// ---------------- socks/mixed client stack ----------------

// ClientOptions configures the tunnel client (the client half of the CLI).
// Listen "" means no local proxy listener: streams are then created through
// Client.DialContext instead of SOCKS connections.
type ClientOptions struct {
	Listen   string // local mixed socks5+http listen addr; "" = no listener
	Server   string // comma-separated zhdata server host:port (multi-port slots)
	UUID     string
	DeviceID string // 16-byte hex; empty = random per process
	Conns    int
	Spread   int
	Train    int
	Migrate  int
	DLConns  int
	SlotBase int
	Verbose  bool

	// Embedder/mobile knobs; zero = today's desktop behaviour.
	SocketBuffer   int        // per-direction socket buffer per session; <=0 = DefaultSocketBuffer (16 MB). Phones need single-digit MB.
	IdleRecycleSec int        // idle-session re-dial age; 0 = desktop 25s/10s, >0 = that age for every pool, <0 = recycling off
	Resolver       ResolverFn // how to resolve the TUNNEL SERVER host (nil = built-in multi-resolver fallback)
}

// ResolverFn resolves a hostname to addresses. See ClientOptions.Resolver.
type ResolverFn func(ctx context.Context, host string) ([]string, error)

// ClientApp is the multi-session tunnel client (socks side). Alias of the
// internal clientApp so Addr/Close stay reachable.
type ClientApp = clientApp

func NewClientApp(o *ClientOptions) (*ClientApp, error) {
	return newClientApp(clientConfig{
		listen:         o.Listen,
		server:         o.Server,
		uuid:           o.UUID,
		deviceID:       o.DeviceID,
		conns:          o.Conns,
		spread:         o.Spread,
		train:          o.Train,
		migrate:        o.Migrate,
		dlconns:        o.DLConns,
		slotbase:       o.SlotBase,
		verbose:        o.Verbose,
		sockbuf:        o.SocketBuffer,
		idleRecycleSec: o.IdleRecycleSec,
		resolver:       o.Resolver,
	})
}

// DeviceIDHex reports the per-process device id (hex) the client authenticates
// with — useful for panel logs and device-limit debugging.
func (a *clientApp) DeviceIDHex() string { return hex.EncodeToString(a.deviceID[:]) }
