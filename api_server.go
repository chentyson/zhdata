//go:build !mobile

package zhdata

// Server-facing public API, split out of api.go so a mobile build
// (`-tags mobile`) can compile the client without ever naming serverApp —
// which would otherwise drag keysource.go's sqlite driver (≈12 MB of
// modernc.org/libc) into the phone binary.

// ServerOptions configures a zhdata server (tunnel endpoint).
type ServerOptions struct {
	Listen        string // comma-separated public ports (required)
	Users         string // comma-separated txt/json/sqlite key sources (required)
	Backend       string // "direct" (default) | socks addr | "zhdata" = byte-level relay upstream
	Upstream      string // with Backend "zhdata": comma-separated upstream zhdata host:port (round-robin per connection)
	MaxClients    int    // compat alias for the session cap
	MaxSessions   int    // concurrent tunnel sessions; <=0 = unlimited
	Decoy         string // host:port to splice non-protocol traffic
	AdminAddr     string // admin API listen address (empty = off)
	AdminToken    string // optional Bearer token for admin /v1/*
	QueryHost     string // reserved account-query hostname (DefaultQueryHost; empty = off)
	QueryURL      string // account source URL for the query handler, %s = uuid (empty = off)
	DLFan         *bool  // v0.16: downlink fan-out (nil/true = on; false disables it entirely)
	DLFanMinBytes int    // v0.16: downlink bytes a stream must carry before it may fan out (0 = 256 KiB default)
	Verbose       bool
}

// Server is a running zhdata server. Type alias of the internal serverApp so
// its methods (Addr/Close/AdminAddr/...) are reachable.
type Server = serverApp

// NewServer binds the tunnel listeners (and the admin API when requested) and
// starts serving. Call Close to stop.
func NewServer(o *ServerOptions) (*Server, error) {
	return newServerApp(serverConfig{
		listen:        o.Listen,
		usersPath:     o.Users,
		backend:       o.Backend,
		upstream:      o.Upstream,
		maxClients:    o.MaxClients,
		maxSessions:   o.MaxSessions,
		decoy:         o.Decoy,
		adminAddr:     o.AdminAddr,
		adminToken:    o.AdminToken,
		queryHost:     o.QueryHost,
		queryURL:      o.QueryURL,
		dlfanOff:      o.DLFan != nil && !*o.DLFan,
		dlfanMinBytes: o.DLFanMinBytes,
		verbose:       o.Verbose,
	})
}
