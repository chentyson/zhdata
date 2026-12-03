package zhdata

// Shared helpers used by BOTH the tunnel client (client.go / client_api.go)
// and the tunnel server (server.go / relay.go / admin.go).
//
// They live here, and NOT in server.go, because the mobile build
// (`go build -tags mobile`) compiles the client half only: every server-only
// file carries `//go:build !mobile`, so anything the client still references
// must be out of those files. Keeping these four symbols in server.go meant a
// client-only build pulled the whole server back in — and with it
// keysource.go's `modernc.org/sqlite`, i.e. ~12 MB of modernc.org/libc in an
// Android .so that never queries a user-key database
// (measured: cmd/zhdata 16.9 MB vs client-only 4.0 MB, android/arm64).

import (
	"fmt"
	"net"
	"strings"
)

// dnsEntry is one cached hostname resolution. Both halves keep their own
// resolver cache (client.go lookupHostClient dials the tunnel server itself;
// server.go lookupHost resolves app targets for the backend dial).
type dnsEntry struct {
	ips  []string
	expA int64 // unixnano expiry
}

// splitCSV splits a comma-separated list, trimming spaces, dropping empties.
func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func addrHost(atyp byte, addr []byte) string {
	switch atyp {
	case atypIPv4:
		return net.IPv4(addr[0], addr[1], addr[2], addr[3]).String()
	case atypIPv6:
		return net.IP(addr).String()
	default:
		return string(addr)
	}
}

func addrStr(atyp byte, addr []byte, port uint16) string {
	return fmt.Sprintf("%s:%d", addrHost(atyp, addr), port)
}
