//go:build all || unit
// +build all unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRing_AddHostIfMissing_Missing(t *testing.T) {
	ring := &ring{}

	host := &HostInfo{hostId: MustRandomUUID().String(), connectAddress: net.IPv4(1, 1, 1, 1)}
	h1, ok := ring.addHostIfMissing(host)
	if ok {
		t.Fatal("host was reported as already existing")
	} else if !h1.Equal(host) {
		t.Fatalf("hosts not equal that are returned %v != %v", h1, host)
	} else if h1 != host {
		t.Fatalf("returned host same pointer: %p != %p", h1, host)
	}
}

func TestRing_AddHostIfMissing_Existing(t *testing.T) {
	ring := &ring{}

	host := &HostInfo{hostId: MustRandomUUID().String(), connectAddress: net.IPv4(1, 1, 1, 1)}
	ring.addHostIfMissing(host)

	h2 := &HostInfo{hostId: host.hostId, connectAddress: net.IPv4(2, 2, 2, 2)}

	h1, ok := ring.addHostIfMissing(h2)
	if !ok {
		t.Fatal("host was not reported as already existing")
	} else if !h1.Equal(host) {
		t.Fatalf("hosts not equal that are returned %v != %v", h1, host)
	} else if h1 != host {
		t.Fatalf("returned host same pointer: %p != %p", h1, host)
	}
}

func newTestRing(t *testing.T, hosts ...*HostInfo) *ring {
	t.Helper()
	r := &ring{}
	for _, host := range hosts {
		_, exists := r.addHostIfMissing(host)
		require.False(t, exists, "host %s added twice", host.HostID())
	}
	return r
}

func TestRingHostByEventAddress(t *testing.T) {
	// A host read from system.local and one read from system.peers, whose
	// native addresses differ from their node-to-node addresses, and a host
	// that listens for clients on every interface.
	local := &HostInfo{
		hostId:           "local",
		connectAddress:   net.ParseIP("203.0.113.1"),
		rpcAddress:       net.ParseIP("192.0.2.1"),
		broadcastAddress: net.ParseIP("198.51.100.1"),
	}
	peer := &HostInfo{
		hostId:         "peer",
		connectAddress: net.ParseIP("203.0.113.2"),
		rpcAddress:     net.ParseIP("192.0.2.2"),
		peer:           net.ParseIP("198.51.100.2"),
	}
	wildcard := &HostInfo{
		hostId:           "wildcard",
		connectAddress:   net.ParseIP("203.0.113.3"),
		rpcAddress:       net.IPv4zero,
		broadcastAddress: net.ParseIP("198.51.100.3"),
	}
	r := newTestRing(t, local, peer, wildcard)

	tests := []struct {
		name string
		ip   net.IP
		want *HostInfo
	}{
		{name: "native address", ip: net.ParseIP("192.0.2.1"), want: local},
		{name: "broadcast address", ip: net.ParseIP("198.51.100.1"), want: local},
		{name: "native address of a peer", ip: net.ParseIP("192.0.2.2"), want: peer},
		{name: "peer address", ip: net.ParseIP("198.51.100.2"), want: peer},
		{name: "broadcast address of a host without a native address", ip: net.ParseIP("198.51.100.3"), want: wildcard},
		{name: "unknown address", ip: net.ParseIP("192.0.2.9")},
		{name: "unspecified address", ip: net.IPv4zero},
		{name: "no address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, ok := r.hostByEventAddress(tt.ip)
			assert.Equal(t, tt.want != nil, ok)
			assert.Same(t, tt.want, host)
		})
	}
}

func TestRingHostByEventAddressPrefersNativeAddress(t *testing.T) {
	shared := net.ParseIP("192.0.2.1")
	newHosts := func() (byNative, byNodeToNode *HostInfo) {
		byNative = &HostInfo{
			hostId:           "native",
			connectAddress:   net.ParseIP("203.0.113.1"),
			rpcAddress:       shared,
			broadcastAddress: net.ParseIP("198.51.100.1"),
		}
		byNodeToNode = &HostInfo{
			hostId:           "node-to-node",
			connectAddress:   net.ParseIP("203.0.113.2"),
			rpcAddress:       net.ParseIP("192.0.2.2"),
			broadcastAddress: shared,
		}
		return byNative, byNodeToNode
	}

	t.Run("added first", func(t *testing.T) {
		byNative, byNodeToNode := newHosts()
		host, ok := newTestRing(t, byNative, byNodeToNode).hostByEventAddress(shared)
		assert.True(t, ok)
		assert.Same(t, byNative, host)
	})
	t.Run("added last", func(t *testing.T) {
		byNative, byNodeToNode := newHosts()
		host, ok := newTestRing(t, byNodeToNode, byNative).hostByEventAddress(shared)
		assert.True(t, ok)
		assert.Same(t, byNative, host)
	})
}

// A node that replaces another takes its addresses while the node it replaced
// is still in the ring.
func TestRingHostByEventAddressReturnsHostAddedLast(t *testing.T) {
	native := net.ParseIP("192.0.2.1")
	nodeToNode := net.ParseIP("198.51.100.1")
	replaced := &HostInfo{hostId: "replaced", connectAddress: native, rpcAddress: native, broadcastAddress: nodeToNode}
	replacement := &HostInfo{hostId: "replacement", connectAddress: native, rpcAddress: native, broadcastAddress: nodeToNode}
	r := newTestRing(t, replaced, replacement)

	for _, ip := range []net.IP{native, nodeToNode} {
		host, ok := r.hostByEventAddress(ip)
		assert.True(t, ok)
		assert.Same(t, replacement, host)
	}

	require.True(t, r.removeHost(replacement.HostID()))
	for _, ip := range []net.IP{native, nodeToNode} {
		host, ok := r.hostByEventAddress(ip)
		assert.True(t, ok)
		assert.Same(t, replaced, host)
	}
}

// A contact point is added to the ring by its connect address alone, and
// learns its other addresses when the ring is refreshed.
func TestRingHostByEventAddressFollowsUpdatedAddresses(t *testing.T) {
	native := net.ParseIP("192.0.2.1")
	nodeToNode := net.ParseIP("198.51.100.1")
	contactPoint := &HostInfo{hostId: "host", connectAddress: net.ParseIP("203.0.113.1")}
	r := newTestRing(t, contactPoint)

	_, ok := r.hostByEventAddress(native)
	require.False(t, ok)

	refreshed := &HostInfo{hostId: "host", connectAddress: net.ParseIP("203.0.113.1"), rpcAddress: native, broadcastAddress: nodeToNode}
	_, exists := r.addOrUpdate(refreshed)
	require.True(t, exists)

	for _, ip := range []net.IP{native, nodeToNode} {
		host, ok := r.hostByEventAddress(ip)
		assert.True(t, ok)
		assert.Same(t, contactPoint, host)
	}

	require.True(t, r.removeHost(contactPoint.HostID()))
	for _, ip := range []net.IP{native, nodeToNode} {
		host, ok := r.hostByEventAddress(ip)
		assert.False(t, ok)
		assert.Nil(t, host)
	}
}
