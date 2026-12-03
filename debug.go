package zhdata

// Debug tracing switches.
//
// These used to be read straight from the environment at package init
// (`os.Getenv("ZHD_DEBUG")`), which works for the desktop CLI but not on a
// phone: gomobile gives you no way to set an environment variable before the
// library's package initializers run, and an iOS network-extension process
// certainly has none. So the mask is now a plain package variable, seeded from
// the environment (the documented CLI behaviour is unchanged) and overridable
// at runtime through SetDebug / ClientConfig.Debug.
//
//	Category        env              bit
//	protocol frames ZHD_DEBUG      DebugFrames
//	per-stream      ZHD_DEBUG2     DebugFlow
//	zhv5 buckets    ZHD_BUCKET     DebugBucket

import (
	"os"
	"sync/atomic"
)

const (
	DebugFrames = 1 << iota // per-frame protocol trace (finest; on top of -loglevel debug)
	DebugFlow               // per-stream inflight/ackedSeq/lane pacing diagnostics
	DebugBucket             // zhv5 bucket upload decision trace
)

var debugMask atomic.Int32

func init() {
	var m int32
	if os.Getenv("ZHD_DEBUG") != "" {
		m |= DebugFrames
	}
	if os.Getenv("ZHD_DEBUG2") != "" {
		m |= DebugFlow
	}
	if os.Getenv("ZHD_BUCKET") != "" {
		m |= DebugBucket
	}
	debugMask.Store(m)
}

// SetDebug replaces the debug bitmask (0 = all tracing off). Process-wide, like
// SetLogLevel. Call before starting a client if you want the first dial traced.
func SetDebug(mask int) { debugMask.Store(int32(mask)) }

// Debug reports the current debug bitmask.
func Debug() int { return int(debugMask.Load()) }

func debugOn(bit int) bool { return debugMask.Load()&int32(bit) != 0 }

// dbg is the DebugFrames protocol-frame trace (on top of -loglevel debug).
func dbg(format string, v ...any) {
	if debugOn(DebugFrames) {
		logDbg("dbg", format, v...)
	}
}
