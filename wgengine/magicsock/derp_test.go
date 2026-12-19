// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package magicsock

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tailscale.com/derp/derphttp"
	"tailscale.com/derp/derpserver"
	"tailscale.com/health"
	"tailscale.com/net/memnet"
	"tailscale.com/net/netcheck"
	"tailscale.com/net/netmon"
	"tailscale.com/tailcfg"
	"tailscale.com/tstest"
	"tailscale.com/types/key"
	"tailscale.com/util/eventbus"
	"tailscale.com/util/eventbus/eventbustest"
)

func CheckDERPHeuristicTimes(t *testing.T) {
	if netcheck.PreferredDERPFrameTime <= frameReceiveRecordRate {
		t.Errorf("PreferredDERPFrameTime too low; should be at least frameReceiveRecordRate")
	}
}

func TestCloseOrReconnectDERPIfCurrentLocked(t *testing.T) {
	const regionID tailcfg.DERPRegionID = 1
	tests := []struct {
		name        string
		pingCurrent bool
		wantClosed  bool
	}{
		{name: "stale-client"},
		{name: "current-client", pingCurrent: true, wantClosed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newConn(t.Logf)
			staleClient := new(derphttp.Client)
			currentClient := new(derphttp.Client)
			cancelCalled := false
			c.activeDerp = map[tailcfg.DERPRegionID]activeDerp{
				regionID: {
					c: currentClient,
					cancel: func() {
						cancelCalled = true
					},
				},
			}
			c.activeDerpCount.Store(1)
			pingClient := staleClient
			if tt.pingCurrent {
				pingClient = currentClient
			}

			c.mu.Lock()
			c.closeOrReconnectDERPIfCurrentLocked(regionID, pingClient, "test-ping-failure")
			ad, ok := c.activeDerp[regionID]
			c.mu.Unlock()

			if gotClosed := !ok; gotClosed != tt.wantClosed {
				t.Errorf("DERP connection closed = %v, want %v", gotClosed, tt.wantClosed)
			}
			if cancelCalled != tt.wantClosed {
				t.Errorf("cancel called = %v, want %v", cancelCalled, tt.wantClosed)
			}
			if ok && ad.c != currentClient {
				t.Errorf("active DERP client = %p, want %p", ad.c, currentClient)
			}
			wantDERPs := 1
			if tt.wantClosed {
				wantDERPs = 0
			}
			if got := c.DERPs(); got != wantDERPs {
				t.Errorf("DERPs() = %d, want %d", got, wantDERPs)
			}
		})
	}
}

func TestForceSetNearestDERP(t *testing.T) {
	derpMap := &tailcfg.DERPMap{
		Regions: map[tailcfg.DERPRegionID]*tailcfg.DERPRegion{
			7: {
				RegionID:   7,
				RegionCode: "test",
				Nodes: []*tailcfg.DERPNode{
					{
						Name:     "7a",
						RegionID: 7,
						HostName: "derp7.test.unused",
						IPv4:     "127.0.0.1",
						IPv6:     "none",
					},
				},
			},
		},
	}

	// Force the real control health check so we can verify force=true bypasses it.
	tstest.Replace(t, &checkControlHealthDuringNearestDERPInTests, true)

	bus := eventbustest.NewBus(t)
	ht := health.NewTracker(bus)
	c := newConn(t.Logf)
	ec := bus.Client("magicsock.Conn.Test")
	c.eventClient = ec
	c.homeDERPChangedPub = eventbus.Publish[HomeDERPChanged](ec)
	c.eventBus = bus
	c.derpMap = derpMap
	c.health = ht

	ht.SetOutOfPollNetMap()

	tw := eventbustest.NewWatcher(t, bus)

	got := c.ForceSetNearestDERP(7)
	if got != 7 {
		t.Fatalf("ForceSetNearestDERP(7) = %d, want 7", got)
	}
	if c.myDerp != 7 {
		t.Errorf("c.myDerp = %d after ForceSetNearestDERP, want 7", c.myDerp)
	}

	if err := eventbustest.Expect(tw, func(e HomeDERPChanged) error {
		if e.Old != 0 || e.New != 7 {
			return fmt.Errorf("got HomeDERPChanged{Old:%d, New:%d}, want {Old:0, New:7}", e.Old, e.New)
		}
		return nil
	}); err != nil {
		t.Errorf("expected HomeDERPChanged event: %v", err)
	}
}

func TestSetDERPMapDoReStun(t *testing.T) {
	derpMap1 := &tailcfg.DERPMap{
		Regions: map[tailcfg.DERPRegionID]*tailcfg.DERPRegion{
			1: {
				RegionID:   1,
				RegionCode: "cph",
				Nodes: []*tailcfg.DERPNode{
					{Name: "1a", RegionID: 1, HostName: "cph.test.unused", IPv4: "127.0.0.1", IPv6: "none"},
				},
			},
		},
	}
	derpMap2 := &tailcfg.DERPMap{
		Regions: map[tailcfg.DERPRegionID]*tailcfg.DERPRegion{
			2: {
				RegionID:   2,
				RegionCode: "inc",
				Nodes: []*tailcfg.DERPNode{
					{Name: "2a", RegionID: 2, HostName: "inc.test.unused", IPv4: "127.0.0.1", IPv6: "none"},
				},
			},
		},
	}

	var reSTUNCalls int
	tstest.Replace(t, &reSTUNHookForTests, func(_ string) {
		reSTUNCalls++
	})

	bus := eventbustest.NewBus(t)
	ht := health.NewTracker(bus)
	// Use WhileTestRunningLogger so the goroutine spawned by setDERPMap
	// (which calls ReSTUN, which logs) doesn't race with test cleanup.
	c := newConn(tstest.WhileTestRunningLogger(t))
	ec := bus.Client("magicsock.Conn.Test")
	c.eventClient = ec
	c.homeDERPChangedPub = eventbus.Publish[HomeDERPChanged](ec)
	c.eventBus = bus
	c.health = ht
	// With a zero private key and everHadKey=true, ReSTUN returns early without
	// spawning updateEndpoints.
	c.everHadKey = true

	// SetDERPMapWithoutReSTUN should not trigger a ReSTUN.
	c.SetDERPMapWithoutReSTUN(derpMap1)
	if reSTUNCalls != 0 {
		t.Errorf("SetDERPMapWithoutReSTUN: got %d ReSTUN calls, want 0", reSTUNCalls)
	}

	// SetDERPMap should trigger a ReSTUN.
	c.SetDERPMap(derpMap2)
	if reSTUNCalls != 1 {
		t.Errorf("SetDERPMap: got %d ReSTUN calls, want 1", reSTUNCalls)
	}
}

func startLocalDERPClient(t *testing.T, useMemnet bool) *derphttp.Client {
	t.Helper()
	srv := derpserver.New(key.NewNode(), t.Logf)
	httpsrv := &http.Server{
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
		Handler:      derpserver.Handler(srv),
	}

	var ln net.Listener
	var dialer func(ctx context.Context, network, addr string) (net.Conn, error)
	if useMemnet {
		ml := memnet.Listen("localhost:0")
		ln = ml
		dialer = ml.Dial
	} else {
		var err error
		ln, err = net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
	}
	go httpsrv.Serve(ln)

	dc, err := derphttp.NewClient(key.NewNode(), "http://"+ln.Addr().String(), t.Logf, netmon.NewStatic())
	if err != nil {
		t.Fatal(err)
	}
	if dialer != nil {
		dc.SetURLDialer(dialer)
	}
	if err := dc.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if _, err := dc.Recv(); err != nil {
				return
			}
		}
	}()

	t.Cleanup(func() {
		dc.Close()
		httpsrv.Close()
		srv.Close()
		wg.Wait()
	})
	return dc
}

func TestMaybeCloseDERPsOnRebind(t *testing.T) {
	const regionID tailcfg.DERPRegionID = 1

	tests := []struct {
		name         string
		useMemnet    bool
		okayLocalIPs []netip.Prefix
		wantClosed   bool
	}{
		{
			name:         "websocket_invalid_local_addr_kept_and_pinged",
			useMemnet:    true,
			okayLocalIPs: []netip.Prefix{netip.MustParsePrefix("192.0.2.1/24")},
			wantClosed:   false,
		},
		{
			name:         "same_subnet_different_host_ip_closed",
			useMemnet:    false,
			okayLocalIPs: []netip.Prefix{netip.MustParsePrefix("127.0.0.2/8")},
			wantClosed:   true,
		},
		{
			name:         "matching_host_ip_kept",
			useMemnet:    false,
			okayLocalIPs: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/8")},
			wantClosed:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dc := startLocalDERPClient(t, tt.useMemnet)
			la, err := dc.LocalAddr()
			if err != nil {
				t.Fatalf("LocalAddr: %v", err)
			}
			if tt.useMemnet && la.IsValid() {
				t.Fatalf("expected invalid LocalAddr for memnet conn, got %v", la)
			}
			if !tt.useMemnet && la.Addr() != netip.MustParseAddr("127.0.0.1") {
				t.Fatalf("expected 127.0.0.1 LocalAddr for tcp4 conn, got %v", la)
			}

			var pingOK atomic.Bool
			c := newConn(func(format string, args ...any) {
				if format == "post-rebind ping of DERP region %d okay" {
					pingOK.Store(true)
				}
				t.Logf(format, args...)
			})
			var cancelCalled atomic.Bool
			c.activeDerp = map[tailcfg.DERPRegionID]activeDerp{
				regionID: {
					c:      dc,
					cancel: func() { cancelCalled.Store(true) },
				},
			}
			c.activeDerpCount.Store(1)

			c.maybeCloseDERPsOnRebind(tt.okayLocalIPs)

			c.mu.Lock()
			_, stillActive := c.activeDerp[regionID]
			c.mu.Unlock()
			if gotClosed := !stillActive; gotClosed != tt.wantClosed {
				t.Errorf("DERP closed = %v, want %v", gotClosed, tt.wantClosed)
			}
			if gotCancel := cancelCalled.Load(); gotCancel != tt.wantClosed {
				t.Errorf("cancelCalled = %v, want %v", gotCancel, tt.wantClosed)
			}
			if !tt.wantClosed {
				deadline := time.Now().Add(2 * time.Second)
				for !pingOK.Load() && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				if !pingOK.Load() {
					t.Errorf("expected post-rebind ping to succeed")
				}
				c.mu.Lock()
				_, stillActive = c.activeDerp[regionID]
				c.mu.Unlock()
				if !stillActive {
					t.Errorf("DERP connection was unexpectedly closed after ping")
				}
			}
		})
	}
}
