// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package main

import (
	"reflect"
	"testing"

	"github.com/karamble/brclientd/internal/config"
)

func TestCertHostsHandlesIPv6AndStatusListen(t *testing.T) {
	cfg := &config.Config{
		ClientRPC: config.ClientRPCOptions{
			Listen: []string{"[::]:7676", "[2001:db8::1]:7676", "0.0.0.0:7676", "rpc.internal:7676"},
		},
		Status: config.StatusOptions{
			Listen: "10.0.0.5:7677",
		},
	}
	got := certHosts(cfg)
	has := func(want string) bool {
		for _, h := range got {
			if h == want {
				return true
			}
		}
		return false
	}
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "2001:db8::1", "rpc.internal", "10.0.0.5"} {
		if !has(want) {
			t.Errorf("certHosts missing %q: got %v", want, got)
		}
	}
	for _, bad := range []string{"[::]", "[2001:db8::1]", "::", "0.0.0.0"} {
		if has(bad) {
			t.Errorf("certHosts unexpectedly included %q: got %v", bad, got)
		}
	}
	// Verify deduplication on repeated addresses.
	cfgDup := &config.Config{
		ClientRPC: config.ClientRPCOptions{Listen: []string{"127.0.0.1:7676", "[::1]:7676"}},
		Status:    config.StatusOptions{Listen: "127.0.0.1:7677"},
	}
	gotDup := certHosts(cfgDup)
	seen := map[string]int{}
	for _, h := range gotDup {
		seen[h]++
		if seen[h] > 1 {
			t.Errorf("duplicate host %q in %v (reflect %v)", h, gotDup, reflect.TypeOf(gotDup))
		}
	}
}

func TestListenHostsLeavesAutomaticNamesOut(t *testing.T) {
	cfg := &config.Config{
		ClientRPC: config.ClientRPCOptions{Listen: []string{"0.0.0.0:7676", "rpc.internal:7676"}},
		Status:    config.StatusOptions{Listen: "10.0.0.5:7677"},
	}
	got := listenHosts(cfg)
	if len(got) != 2 || got[0] != "rpc.internal" || got[1] != "10.0.0.5" {
		t.Fatalf("listenHosts = %v, want [rpc.internal 10.0.0.5]", got)
	}
}
