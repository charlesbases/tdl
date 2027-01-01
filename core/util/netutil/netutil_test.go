package netutil

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHTTPConnectDialerSuccessAndAuth(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	var (
		gotMethod string
		gotHost   string
		gotAuth   string
		done      = make(chan struct{})
	)

	go func() {
		defer close(done)
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		req, readErr := http.ReadRequest(bufio.NewReader(conn))
		if readErr != nil {
			return
		}
		gotMethod = req.Method
		gotHost = req.Host
		gotAuth = req.Header.Get("Proxy-Authorization")

		_, _ = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
		buf := make([]byte, 4)
		if _, rerr := io.ReadFull(conn, buf); rerr == nil {
			_, _ = conn.Write(buf)
		}
	}()

	d, err := NewProxy("http://user:pass@" + ln.Addr().String())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := d.DialContext(ctx, "tcp", "91.108.56.106:443")
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = conn.Write([]byte("ping"))
	require.NoError(t, err)
	reply := make([]byte, 4)
	_, err = io.ReadFull(conn, reply)
	require.NoError(t, err)
	require.Equal(t, "ping", string(reply))

	<-done
	require.Equal(t, http.MethodConnect, gotMethod)
	require.Equal(t, "91.108.56.106:443", gotHost)
	require.Equal(t, "Basic dXNlcjpwYXNz", gotAuth)
}

func TestHTTPConnectDialerCancelsWhenProxyHangs(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr == nil {
			accepted <- conn
		}
	}()

	d, err := NewProxy("http://" + ln.Addr().String())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()

	start := time.Now()
	conn, err := d.DialContext(ctx, "tcp", "91.108.56.106:443")
	elapsed := time.Since(start)

	require.Error(t, err)
	require.Nil(t, conn)
	require.Less(t, elapsed, 400*time.Millisecond, "CONNECT handshake must abort promptly on ctx deadline")

	select {
	case srvConn := <-accepted:
		_ = srvConn.Close()
	case <-time.After(time.Second):
	}

	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 20*time.Millisecond, "CONNECT dialer leaked goroutine")
}
