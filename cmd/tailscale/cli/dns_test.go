// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package cli

import (
	"context"
	"strings"
	"testing"

	"tailscale.com/cmd/tailscale/tsdnsjsonv0"
)

func TestRunDNSQueryArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "no_args",
			args:    []string{},
			wantErr: "missing required argument: name",
		},
		{
			name:    "flag_after_name",
			args:    []string{"example.com", "--json"},
			wantErr: "unexpected flags after query name: --json",
		},
		{
			name:    "flag_after_name_and_type",
			args:    []string{"example.com", "AAAA", "--json"},
			wantErr: "unexpected flags after query name: --json",
		},
		{
			name:    "extra_args_after_type",
			args:    []string{"example.com", "AAAA", "extra"},
			wantErr: "unexpected extra arguments: extra",
		},
		{
			name:    "multiple_extra_args",
			args:    []string{"example.com", "AAAA", "extra1", "extra2"},
			wantErr: "unexpected extra arguments: extra1 extra2",
		},
		{
			name:    "non_flag_then_flag",
			args:    []string{"example.com", "AAAA", "foo", "--json"},
			wantErr: "unexpected flags after query name: --json",
		},
		{
			name:    "multiple_misplaced_flags",
			args:    []string{"example.com", "--json", "--verbose"},
			wantErr: "unexpected flags after query name: --json, --verbose",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := runDNSQuery(context.Background(), tt.args)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}

func TestFormatDNSQueryTextResolvers(t *testing.T) {
	tests := []struct {
		name      string
		resp      *tsdnsjsonv0.QueryResponse
		want      string
		forbidAll []string
	}{
		{
			name: "answered_locally_by_magicdns",
			resp: &tsdnsjsonv0.QueryResponse{
				Name:         "node.tailnet.ts.net",
				QueryType:    "A",
				ResponseCode: "RCodeSuccess",
			},
			want:      "Answered locally by MagicDNS",
			forbidAll: []string{"Multiple resolvers available", "Forwarding to resolver"},
		},
		{
			name: "no_upstream_resolvers_servfail",
			resp: &tsdnsjsonv0.QueryResponse{
				Name:         "example.com",
				QueryType:    "A",
				ResponseCode: "RCodeServerFailure",
			},
			want:      "No upstream resolvers available",
			forbidAll: []string{"Multiple resolvers available"},
		},
		{
			name: "single_upstream_resolver",
			resp: &tsdnsjsonv0.QueryResponse{
				Name:         "corp.example.com",
				QueryType:    "A",
				Resolvers:    []tsdnsjsonv0.ResolverInfo{{Addr: "100.1.2.3"}},
				ResponseCode: "RCodeSuccess",
			},
			want: "Forwarding to resolver: 100.1.2.3",
		},
		{
			name: "multiple_upstream_resolvers",
			resp: &tsdnsjsonv0.QueryResponse{
				Name:         "corp.example.com",
				QueryType:    "A",
				Resolvers:    []tsdnsjsonv0.ResolverInfo{{Addr: "1.1.1.1"}, {Addr: "8.8.8.8"}},
				ResponseCode: "RCodeSuccess",
			},
			want: "Multiple resolvers available:",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatDNSQueryText(tt.resp)
			if !strings.Contains(got, tt.want) {
				t.Errorf("formatDNSQueryText output:\n%s\nwant substring %q", got, tt.want)
			}
			for _, forbid := range tt.forbidAll {
				if strings.Contains(got, forbid) {
					t.Errorf("formatDNSQueryText output:\n%s\nmust not contain %q", got, forbid)
				}
			}
		})
	}
}
