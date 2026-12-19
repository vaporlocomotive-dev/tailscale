// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package derphttp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tailscale.com/derp"
	"tailscale.com/derp/derpserver"
	"tailscale.com/feature/buildfeatures"
	"tailscale.com/net/netmon"
	"tailscale.com/tailcfg"
	"tailscale.com/tstest"
	"tailscale.com/types/key"
)

func TestConnectNon101ResponseBodyBounded(t *testing.T) {
	const (
		serverResponseBodySize = 1 << 20

		// The error wraps the %q-quoted body in a fixed prefix: caller, target URL,
		// and HTTP status. That's 102 bytes for an IPv4 loopback URL with a 5-digit
		// ephemeral port; an [::1] fallback or a shorter port only shrink it, so 102
		// is an upper bound.
		maxErrPrefixLen = 102
		maxWantLen      = maxErrBodyBytes + maxErrPrefixLen
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		// Write far more than the client's cap, to test that it bounds the read.
		w.Write(bytes.Repeat([]byte("A"), serverResponseBodySize))
	}))
	defer srv.Close()

	c, err := NewClient(key.NewNode(), srv.URL+"/derp", t.Logf, netmon.NewStatic())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	err = c.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded against a server that never sent 101; want error")
	}
	msg := err.Error()

	msgLen := len(msg)
	if msgLen > maxWantLen {
		t.Errorf("error string is %d bytes (server sent a %d byte body); want <= %d. "+
			"Is the io.LimitReader around the response body still there?",
			msgLen, serverResponseBodySize, maxWantLen)
	}
	// The server sends far more than the cap, so a short message means the read was truncated too aggressively.
	if msgLen < maxErrBodyBytes {
		t.Errorf("error string is too short: %d bytes; want >= %d", msgLen, maxErrBodyBytes)
	}
	if !strings.Contains(msg, "400 Bad Request") {
		t.Errorf("error %q does not include the HTTP status", msg)
	}
}

func TestConnectTLSMetrics(t *testing.T) {
	if !buildfeatures.HasClientMetrics {
		t.Skip("client metrics disabled")
	}

	tests := []struct {
		name         string
		useTLS       bool
		serverCurves []tls.CurveID
		wantPQ       int64
		wantClassic  int64
	}{
		{
			name:   "https_pq",
			useTLS: true,
			wantPQ: 1,
		},
		{
			name:         "https_classic",
			useTLS:       true,
			serverCurves: []tls.CurveID{tls.X25519, tls.CurveP256},
			wantClassic:  1,
		},
		{
			name:   "http",
			useTLS: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ds := derpserver.New(key.NewNode(), t.Logf)
			defer ds.Close()

			hs := httptest.NewUnstartedServer(derpserver.Handler(ds))
			if tt.useTLS {
				if tt.serverCurves != nil {
					hs.TLS = &tls.Config{CurvePreferences: tt.serverCurves}
				}
				hs.StartTLS()
			} else {
				hs.Start()
			}
			defer hs.Close()

			pqBefore := metricConnectTLSPQ.Value()
			classicBefore := metricConnectTLSClassic.Value()

			c, err := NewClient(key.NewNode(), hs.URL+"/derp", t.Logf, netmon.NewStatic())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if tt.useTLS {
				roots := x509.NewCertPool()
				roots.AddCert(hs.Certificate())
				c.TLSConfig = &tls.Config{RootCAs: roots}
			}

			if err := c.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}

			if got := metricConnectTLSPQ.Value() - pqBefore; got != tt.wantPQ {
				t.Errorf("metricConnectTLSPQ delta = %d; want %d", got, tt.wantPQ)
			}
			if got := metricConnectTLSClassic.Value() - classicBefore; got != tt.wantClassic {
				t.Errorf("metricConnectTLSClassic delta = %d; want %d", got, tt.wantClassic)
			}
		})
	}
}

type closeTrackingConn struct {
	net.Conn
	closed   atomic.Bool
	once     sync.Once
	closedCh chan struct{}
}

func newCloseTrackingConn(c net.Conn) *closeTrackingConn {
	return &closeTrackingConn{
		Conn:     c,
		closedCh: make(chan struct{}),
	}
}

func (c *closeTrackingConn) Close() error {
	c.closed.Store(true)
	c.once.Do(func() { close(c.closedCh) })
	return c.Conn.Close()
}

func TestDialRegionTLSClosesTCPConnOnHandshakeError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srvDone := make(chan struct{})
	t.Cleanup(func() { close(srvDone) })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.Write([]byte("NOT TLS\r\n"))
		<-srvDone
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	reg := &tailcfg.DERPRegion{
		RegionID:   1,
		RegionCode: "test",
		Nodes: []*tailcfg.DERPNode{{
			Name:     "1a",
			RegionID: 1,
			HostName: "127.0.0.1",
			IPv4:     "127.0.0.1",
			DERPPort: port,
		}},
	}
	c := NewRegionClient(key.NewNode(), t.Logf, netmon.NewStatic(), func() *tailcfg.DERPRegion { return reg })
	defer c.Close()

	var tracked atomic.Pointer[closeTrackingConn]
	c.SetURLDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", ln.Addr().String())
		if err != nil {
			return nil, err
		}
		tc := newCloseTrackingConn(conn)
		tracked.Store(tc)
		return tc, nil
	})

	_, _, _, err = c.DialRegionTLS(context.Background(), reg)
	if err == nil {
		t.Fatal("DialRegionTLS succeeded against non-TLS server; want error")
	}
	tc := tracked.Load()
	if tc == nil {
		t.Fatal("dialer was never called")
	}
	if !tc.closed.Load() {
		t.Fatal("tcpConn was not closed after TLS handshake failure")
	}
}

func TestConnectWebsocketEmptyRegionNodes(t *testing.T) {
	if !canWebsockets {
		t.Skip("built without ts_debug_websockets")
	}
	t.Setenv("TS_DEBUG_DERP_WS_CLIENT", "true")

	reg := &tailcfg.DERPRegion{
		RegionID:   1,
		RegionCode: "test",
		Nodes:      nil,
	}
	c := NewRegionClient(key.NewNode(), t.Logf, netmon.NewStatic(), func() *tailcfg.DERPRegion { return reg })
	defer c.Close()

	err := c.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded with empty region nodes; want error")
	}
	if !strings.Contains(err.Error(), "no nodes") {
		t.Fatalf("Connect error = %q; want substring %q", err.Error(), "no nodes")
	}
}

func TestConnectWebsocketClosesConnOnNewClientError(t *testing.T) {
	if !canWebsockets {
		t.Skip("built without ts_debug_websockets")
	}
	t.Setenv("TS_DEBUG_DERP_WS_CLIENT", "true")

	var tracked atomic.Pointer[closeTrackingConn]
	tstest.Replace(t, &dialWebsocketFunc, func(ctx context.Context, urlStr string) (net.Conn, *tls.ConnectionState, error) {
		clientEnd, serverEnd := net.Pipe()
		serverEnd.Close()
		tc := newCloseTrackingConn(clientEnd)
		tracked.Store(tc)
		return tc, nil, nil
	})

	c, err := NewClient(key.NewNode(), "https://derp.example.com/derp", t.Logf, netmon.NewStatic())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	err = c.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded on closed pipe; want error")
	}
	tc := tracked.Load()
	if tc == nil {
		t.Fatal("dialWebsocketFunc was never called")
	}
	select {
	case <-tc.closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("websocket conn was not closed after derp.NewClient failure")
	}
}

func TestConnectWebsocketSetsAtomicStateAndLocalAddr(t *testing.T) {
	if !canWebsockets {
		t.Skip("built without ts_debug_websockets")
	}
	t.Setenv("TS_DEBUG_DERP_WS_CLIENT", "true")

	const meshKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	ds := derpserver.New(key.NewNode(), t.Logf)
	if err := ds.SetMeshKey(meshKey); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ds.Close() })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		ln.Close()
	})
	go func() {
		srvConn, err := ln.Accept()
		if err != nil {
			return
		}
		defer srvConn.Close()
		brw := bufio.NewReadWriter(bufio.NewReader(srvConn), bufio.NewWriter(srvConn))
		ds.Accept(ctx, srvConn, brw, srvConn.RemoteAddr().String())
	}()

	tstest.Replace(t, &dialWebsocketFunc, func(ctx context.Context, urlStr string) (net.Conn, *tls.ConnectionState, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", ln.Addr().String())
		return conn, nil, err
	})

	clientKey := key.NewNode()
	c, err := NewClient(clientKey, "https://derp.example.com/derp", t.Logf, netmon.NewStatic())
	if err != nil {
		t.Fatal(err)
	}
	parsedMeshKey, err := key.ParseDERPMesh(meshKey)
	if err != nil {
		t.Fatal(err)
	}
	c.MeshKey = parsedMeshKey
	c.WatchConnectionChanges = true
	t.Cleanup(func() { c.Close() })

	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if st := c.atomicState.Load(); !st.Connected {
		t.Fatalf("atomicState = %+v; want Connected=true", st)
	}
	la, err := c.LocalAddr()
	if err != nil || !la.IsValid() {
		t.Fatalf("LocalAddr() = (%v, %v); want valid AddrPort and nil error", la, err)
	}

	type recvResult struct {
		msg derp.ReceivedMessage
		err error
	}
	ch := make(chan recvResult, 1)
	go func() {
		for {
			msg, err := c.Recv()
			if err == nil {
				if _, isInfo := msg.(derp.ServerInfoMessage); isInfo {
					continue
				}
			}
			ch <- recvResult{msg, err}
			return
		}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("Recv after WatchConnectionChanges: %v", res.err)
		}
		pp, ok := res.msg.(derp.PeerPresentMessage)
		if !ok || pp.Key != clientKey.Public() {
			t.Fatalf("Recv got %T (%+v); want PeerPresentMessage for %v", res.msg, res.msg, clientKey.Public())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PeerPresentMessage (WatchConnectionChanges was not sent)")
	}
}
