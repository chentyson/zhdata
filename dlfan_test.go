package zhdata

// v0.16 downlink fan-out tests: one bulk DOWNLOAD must spread across the
// client's sessions exactly like a bulk upload does, reassemble in order at
// the client, survive a dead fan lane, and stay single-lane when disabled.

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func dlfanBody(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + i>>8)
	}
	return b
}

// dlfanServe writes body in paced chunks so a mid-download event (lane kill)
// lands while bytes are still flowing.
func dlfanServe(body []byte, chunk int, pace time.Duration) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f, ok := w.(http.Flusher); ok {
			_ = f
		}
		for off := 0; off < len(body); off += chunk {
			end := off + chunk
			if end > len(body) {
				end = len(body)
			}
			w.Write(body[off:end])
			if pace > 0 {
				time.Sleep(pace)
			}
		}
	}))
}

// dlfanGet fetches the target through the SOCKS listener and returns the raw
// response body (headers stripped).
func dlfanGet(t *testing.T, socksAddr, host string, port uint16, timeout time.Duration) ([]byte, error) {
	t.Helper()
	c, err := socksDial(socksAddr, atypDomain, []byte(host), port)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(timeout))
	if _, err = c.Write([]byte("GET / HTTP/1.0\r\n\r\n")); err != nil {
		return nil, err
	}
	b, err := io.ReadAll(c)
	if err != nil {
		return nil, err
	}
	if i := bytes.Index(b, []byte("\r\n\r\n")); i >= 0 {
		b = b[i+4:]
	}
	return b, nil
}

func TestDlFanSingleStreamDownload(t *testing.T) {
	body := dlfanBody(3 << 20)
	target := dlfanServe(body, 64<<10, 0)
	defer target.Close()
	host, port := splitHostPort(t, target.URL)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, "dlfan-user"),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli, err := newClientApp(clientConfig{
		listen: "127.0.0.1:0",
		server: srv.Addr(),
		uuid:   "dlfan-user",
		conns:  8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	waitFor(t, func() bool { return srv.estab.Load() >= 8 }, "eight slot sessions")

	got, err := dlfanGet(t, cli.Addr(), host, port, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("fanned download corrupted: got %d bytes, want %d", len(got), len(body))
	}
	if srv.dfanStreams.Load() < 1 {
		t.Fatal("server never fanned the download out")
	}
	if srv.dfanLanes.Load() < 2 {
		t.Fatalf("fan used fewer than 2 lanes (dfanLanes=%d)", srv.dfanLanes.Load())
	}
}

func TestDlFanDisabledKeepsSingleLane(t *testing.T) {
	body := dlfanBody(1 << 20)
	target := dlfanServe(body, 64<<10, 0)
	defer target.Close()
	host, port := splitHostPort(t, target.URL)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, "dlfan-off-user"),
		backend:   "direct",
		dlfanOff:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli, err := newClientApp(clientConfig{
		listen: "127.0.0.1:0",
		server: srv.Addr(),
		uuid:   "dlfan-off-user",
		conns:  8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	waitFor(t, func() bool { return srv.estab.Load() >= 8 }, "eight slot sessions")

	got, err := dlfanGet(t, cli.Addr(), host, port, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("download corrupted with fan disabled: got %d bytes", len(got))
	}
	if n := srv.dfanStreams.Load(); n != 0 {
		t.Fatalf("dlfanOff did not suppress fan-out (%d stream(s) fanned)", n)
	}
}

func TestDlFanLaneDeathReplay(t *testing.T) {
	// 8 MB paced over ~2.5 s; kill one fan lane shortly after the fan starts
	// so its in-flight frames are lost. The server-side lane death (and/or
	// the client's hole report) must replay them over the survivors and the
	// download must still complete byte-exact.
	body := dlfanBody(8 << 20)
	target := dlfanServe(body, 32<<10, 8*time.Millisecond)
	defer target.Close()
	host, port := splitHostPort(t, target.URL)

	srv, err := newServerApp(serverConfig{
		listen:    "127.0.0.1:0",
		usersPath: usersFileWith(t, "dlfan-replay-user"),
		backend:   "direct",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli, err := newClientApp(clientConfig{
		listen: "127.0.0.1:0",
		server: srv.Addr(),
		uuid:   "dlfan-replay-user",
		conns:  6,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	waitFor(t, func() bool { return srv.estab.Load() >= 6 }, "six slot sessions")

	type result struct {
		b   []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		b, err := dlfanGet(t, cli.Addr(), host, port, 90*time.Second)
		ch <- result{b, err}
	}()

	waitFor(t, func() bool { return srv.dfanStreams.Load() >= 1 }, "fan active")
	time.Sleep(120 * time.Millisecond) // let frames flow on every lane

	// Kill a FAN lane, never the home session: owner death kills the whole
	// stream by design (the downlink pump and backend state ride it), while a
	// fan-lane death must be recovered by replay over the survivors.
	cli.mu.Lock()
	var victim *cConn
	for _, s := range cli.streams {
		for _, cn := range s.dlLanes {
			if cn.sess != nil && cn != s.home {
				victim = cn
				break
			}
		}
		if victim != nil {
			break
		}
	}
	cli.mu.Unlock()
	if victim == nil {
		t.Fatal("no fan lane with a live session to kill")
	}
	victim.sess.close() // frames queued inside this TCP are gone

	r := <-ch
	if r.err != nil {
		t.Fatalf("download failed after lane death: %v", r.err)
	}
	if !bytes.Equal(r.b, body) {
		t.Fatalf("download corrupted after lane death: got %d bytes, want %d", len(r.b), len(body))
	}
}
