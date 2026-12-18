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

// TestRing_GetHostByIP_AddressFilledInLater verifies that getHostByIP finds a
// host by its current node-to-node address. A host read from system.peers starts
// with only a peer address. HostInfo.update can later fill in a broadcast
// address, which then takes precedence.
func TestRing_GetHostByIP_AddressFilledInLater(t *testing.T) {
	ring := &ring{}

	host := &HostInfo{
		hostId:         MustRandomUUID().String(),
		connectAddress: net.IPv4(1, 1, 1, 1),
		peer:           net.IPv4(1, 1, 1, 1),
	}
	ring.addHostIfMissing(host)
	host.update(&HostInfo{broadcastAddress: net.IPv4(2, 2, 2, 2)})

	if h, ok := ring.getHostByIP(net.IPv4(2, 2, 2, 2)); !ok || h != host {
		t.Fatalf("getHostByIP(2.2.2.2) = (%v, %v), want the host", h, ok)
	}
}

// TestRing_GetHostByIP_RemovedHost verifies that getHostByIP finds neither the
// old nor the new address of a host whose address changed before it was removed.
func TestRing_GetHostByIP_RemovedHost(t *testing.T) {
	ring := &ring{}

	host := &HostInfo{
		hostId:         MustRandomUUID().String(),
		connectAddress: net.IPv4(1, 1, 1, 1),
		peer:           net.IPv4(1, 1, 1, 1),
	}
	ring.addHostIfMissing(host)
	host.update(&HostInfo{broadcastAddress: net.IPv4(2, 2, 2, 2)})
	ring.removeHost(host.HostID())

	for _, ip := range []net.IP{net.IPv4(1, 1, 1, 1), net.IPv4(2, 2, 2, 2)} {
		if h, ok := ring.getHostByIP(ip); ok || h != nil {
			t.Fatalf("getHostByIP(%v) = (%v, %v) after the host was removed, want (nil, false)", ip, h, ok)
		}
	}
}

// TestRing_GetHostByIP_SharedAddress verifies that when several hosts share a
// node-to-node address, getHostByIP returns the most recently added one, and
// that removing it leaves the other host findable.
func TestRing_GetHostByIP_SharedAddress(t *testing.T) {
	ring := &ring{}

	newHost := func() *HostInfo {
		return &HostInfo{
			hostId:         MustRandomUUID().String(),
			connectAddress: net.IPv4(1, 1, 1, 1),
			peer:           net.IPv4(1, 1, 1, 1),
		}
	}
	older, newer := newHost(), newHost()
	ring.addHostIfMissing(older)
	ring.addHostIfMissing(newer)

	if h, ok := ring.getHostByIP(net.IPv4(1, 1, 1, 1)); !ok || h != newer {
		t.Fatalf("getHostByIP(1.1.1.1) = (%v, %v), want the newer host", h, ok)
	}

	ring.removeHost(newer.HostID())
	if h, ok := ring.getHostByIP(net.IPv4(1, 1, 1, 1)); !ok || h != older {
		t.Fatalf("getHostByIP(1.1.1.1) = (%v, %v) after removing the newer host, want the older host", h, ok)
	}
}

// TestRing_GetHostByIP_UnspecifiedAddress verifies that getHostByIP doesn't
// match a host that has neither a broadcast nor a peer address.
func TestRing_GetHostByIP_UnspecifiedAddress(t *testing.T) {
	ring := &ring{}
	ring.addHostIfMissing(&HostInfo{hostId: MustRandomUUID().String(), connectAddress: net.IPv4(1, 1, 1, 1)})

	for _, ip := range []net.IP{nil, net.IPv4zero} {
		if h, ok := ring.getHostByIP(ip); ok {
			t.Fatalf("getHostByIP(%v) = (%v, true), want no match", ip, h)
		}
	}
}
