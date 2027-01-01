package netutil

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-faster/errors"
	"golang.org/x/net/proxy"
)

const (
	defaultDialTimeout      = 10 * time.Second
	defaultKeepAlive        = 15 * time.Second
	defaultHandshakeTimeout = 15 * time.Second
)

func NewProxy(proxyUrl string) (proxy.ContextDialer, error) {
	u, err := url.Parse(proxyUrl)
	if err != nil {
		return nil, errors.Wrap(err, "parse proxy url")
	}

	baseDialer := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: defaultKeepAlive,
	}

	switch strings.ToLower(u.Scheme) {
	case "http", "https":
		return newHTTPConnectDialer(u, baseDialer)
	default:
		dialer, err := proxy.FromURL(u, baseDialer)
		if err != nil {
			return nil, errors.Wrap(err, "proxy from url")
		}
		if d, ok := dialer.(proxy.ContextDialer); ok {
			return d, nil
		}
		return nil, errors.New("proxy dialer is not ContextDialer")
	}
}

// httpConnectDialer implements a context-cancelable HTTP(S) CONNECT proxy dialer
// with explicit handshake deadlines so proxy node switches cannot hang DialContext.
type httpConnectDialer struct {
	scheme     string
	proxyAddr  string
	serverName string
	authHeader string
	forward    *net.Dialer
}

func newHTTPConnectDialer(u *url.URL, forward *net.Dialer) (*httpConnectDialer, error) {
	host := u.Hostname()
	if host == "" {
		return nil, errors.Errorf("empty proxy host: %s", u.String())
	}
	port := u.Port()
	if port == "" {
		if strings.EqualFold(u.Scheme, "https") {
			port = "443"
		} else {
			port = "80"
		}
	}

	var authHeader string
	if u.User != nil {
		password, _ := u.User.Password()
		raw := u.User.Username() + ":" + password
		authHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
	}

	return &httpConnectDialer{
		scheme:     strings.ToLower(u.Scheme),
		proxyAddr:  net.JoinHostPort(host, port),
		serverName: host,
		authHeader: authHeader,
		forward:    forward,
	}, nil
}

func (d *httpConnectDialer) Dial(network, addr string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, addr)
}

func (d *httpConnectDialer) DialContext(ctx context.Context, _ string, addr string) (net.Conn, error) {
	nc, err := d.forward.DialContext(ctx, "tcp", d.proxyAddr)
	if err != nil {
		return nil, errors.Wrap(err, "dial proxy")
	}

	// 将 ctx 取消和握手超时绑定到连接 deadline，避免节点切换或代理挂起时 ReadResponse 永久阻塞。
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(defaultHandshakeTimeout)
	}
	if err := nc.SetDeadline(deadline); err != nil {
		_ = nc.Close()
		return nil, errors.Wrap(err, "set proxy deadline")
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = nc.SetDeadline(time.Now())
	})

	if d.scheme == "https" {
		tlsConn := tls.Client(nc, &tls.Config{
			InsecureSkipVerify: true,
			ServerName:         d.serverName,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			stopCancel()
			_ = tlsConn.Close()
			return nil, errors.Wrap(err, "proxy tls handshake")
		}
		nc = tlsConn
	}

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: addr},
		Host:   addr,
		Header: make(http.Header),
	}
	if d.authHeader != "" {
		req.Header.Set("Proxy-Authorization", d.authHeader)
	}

	if err := req.Write(nc); err != nil {
		stopCancel()
		_ = nc.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Wrap(err, "write proxy CONNECT")
	}

	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		stopCancel()
		_ = nc.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Wrap(err, "read proxy CONNECT response")
	}
	if resp.StatusCode != http.StatusOK {
		stopCancel()
		_ = nc.Close()
		return nil, fmt.Errorf("proxy CONNECT rejected: %s", resp.Status)
	}

	if !stopCancel() {
		_ = nc.Close()
		return nil, ctx.Err()
	}
	if err := nc.SetDeadline(time.Time{}); err != nil {
		_ = nc.Close()
		return nil, errors.Wrap(err, "clear proxy deadline")
	}

	if br.Buffered() > 0 {
		return &bufferedConn{Conn: nc, br: br}, nil
	}
	return nc, nil
}

type bufferedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.br.Read(p)
}
