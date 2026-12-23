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
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEventDebounce(t *testing.T) {
	const eventCount = 150
	wg := &sync.WaitGroup{}
	wg.Add(1)

	eventsSeen := 0
	debouncer := newEventDebouncer("testDebouncer", func(events []frame) {
		defer wg.Done()
		eventsSeen += len(events)
	}, &defaultLogger{})
	defer debouncer.stop()

	for i := 0; i < eventCount; i++ {
		debouncer.debounce(&statusChangeEventFrame{
			change: "UP",
			host:   net.IPv4(127, 0, 0, 1),
			port:   9042,
		})
	}

	wg.Wait()
	if eventCount != eventsSeen {
		t.Fatalf("expected to see %d events but got %d", eventCount, eventsSeen)
	}
}

// A server names the node of an UP or DOWN event by an address of its own,
// which is not the address the session connects to the node at.
func TestSessionFindsHostOfStatusChangeEvent(t *testing.T) {
	native := net.ParseIP("192.0.2.1")
	nodeToNode := net.ParseIP("198.51.100.1")

	tests := []struct {
		name    string
		eventIP net.IP
	}{
		{name: "native address, as Cassandra sends", eventIP: native},
		{name: "node-to-node address, as ScyllaDB sends", eventIP: nodeToNode},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := NewTestServer(t, defaultProto, context.Background())
			defer srv.Stop()

			listener := &hostDownCounter{}
			cluster := testCluster(defaultProto, srv.Address)
			cluster.NumConns = 1
			cluster.ReconnectInterval = 0
			cluster.Metadata.HostListener.HostStateChangeListener = listener
			session, err := cluster.CreateSession()
			require.NoError(t, err)
			defer session.Close()

			srvAddr, srvPort, err := net.SplitHostPort(srv.Address)
			require.NoError(t, err)
			port, err := strconv.Atoi(srvPort)
			require.NoError(t, err)
			host := &HostInfo{
				hostId:           "host",
				connectAddress:   net.ParseIP(srvAddr),
				port:             port,
				rpcAddress:       native,
				broadcastAddress: nodeToNode,
				// A version that reports itself UP once it accepts connections,
				// so the session reconnects without waiting.
				version: cassVersion{Major: 2, Minor: 2},
			}
			_, exists := session.ring.addHostIfMissing(host)
			require.False(t, exists)
			session.startPoolFill(host)
			pool, ok := session.pool.getPool(host)
			require.True(t, ok)
			waitForFill(t, pool)

			session.handleNodeDown(tt.eventIP, port)
			require.False(t, host.IsUp(), "host marked down")
			_, ok = session.pool.getPool(host)
			assert.False(t, ok, "pool of the host marked down")
			assert.EqualValues(t, 1, listener.downs.Load(), "hosts reported down")

			session.handleNodeUp(tt.eventIP, port)
			require.Eventually(t, host.IsUp, 5*time.Second, time.Millisecond, "host marked up")
			_, ok = session.pool.getPool(host)
			assert.True(t, ok, "pool of the host marked up")
		})
	}
}
