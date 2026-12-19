// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

//go:build !ts_omit_drive

package ipnlocal

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"tailscale.com/tailcfg"
	"tailscale.com/tstest"
	"tailscale.com/types/netmap"
)

func TestParseDriveFileExtensionForLog(t *testing.T) {
	tests := []struct {
		path string
		want string
	}{
		{"/v0/drive/a.gif", ".gif"},
		{"/v0/drive/a.g i f", ".gif"},
		{"/v0/drive/a.gif\t\n\r\u00a0", ".gif"},
		{`/v0/drive/a.g"if`, "removed"},
		{"/v0/drive/readme", "unknown"},
	}
	for _, tt := range tests {
		if got := parseDriveFileExtensionForLog(tt.path); got != tt.want {
			t.Errorf("parseDriveFileExtensionForLog(%q) = %q, want %q", tt.path, got, tt.want)
		}
	}
}

func TestPeerAPIDrivePrefixMatching(t *testing.T) {
	selfNode := &tailcfg.Node{
		Addresses: []netip.Prefix{
			netip.MustParsePrefix("100.100.100.101/32"),
		},
	}
	lb := newTestLocalBackend(t)
	lb.clock = &tstest.Clock{}
	lb.currentNode().SetNetMap(&netmap.NetworkMap{SelfNode: selfNode.View()})
	h := &peerAPIHandler{
		selfNode: selfNode.View(),
		peerNode: (&tailcfg.Node{ComputedName: "peer"}).View(),
		ps:       &peerAPIServer{b: lb},
	}

	tests := []struct {
		path     string
		wantBody string
	}{
		{"/v0/drive", "taildrive not enabled"},
		{"/v0/drive/", "taildrive not enabled"},
		{"/v0/drive/share/file.txt", "taildrive not enabled"},
		{"/v0/drivefoo", "unsupported peerapi path"},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(http.MethodGet, "http://peer"+tt.path, nil)
		req.Host = "peer"
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusNotFound {
			t.Errorf("GET %s: status = %d, want 404 (body=%q)", tt.path, rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), tt.wantBody) {
			t.Errorf("GET %s: body = %q, want substring %q", tt.path, rr.Body.String(), tt.wantBody)
		}
	}
}
