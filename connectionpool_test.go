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
	"crypto/tls"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSetupTLSConfig(t *testing.T) {
	tests := []struct {
		name                       string
		opts                       *SslOptions
		expectedInsecureSkipVerify bool
	}{
		{
			name: "Config nil, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
			},
			expectedInsecureSkipVerify: true,
		},
		{
			name: "Config nil, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify false, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
				Config: &tls.Config{
					InsecureSkipVerify: false,
				},
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify true, EnableHostVerification false",
			opts: &SslOptions{
				EnableHostVerification: false,
				Config: &tls.Config{
					InsecureSkipVerify: true,
				},
			},
			expectedInsecureSkipVerify: true,
		},
		{
			name: "Config.InsecureSkipVerify false, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
				Config: &tls.Config{
					InsecureSkipVerify: false,
				},
			},
			expectedInsecureSkipVerify: false,
		},
		{
			name: "Config.InsecureSkipVerify true, EnableHostVerification true",
			opts: &SslOptions{
				EnableHostVerification: true,
				Config: &tls.Config{
					InsecureSkipVerify: true,
				},
			},
			expectedInsecureSkipVerify: false,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			tlsConfig, err := setupTLSConfig(test.opts)
			if err != nil {
				t.Fatalf("unexpected error %q", err.Error())
			}
			if tlsConfig.InsecureSkipVerify != test.expectedInsecureSkipVerify {
				t.Fatalf("got %v, but expected %v", tlsConfig.InsecureSkipVerify,
					test.expectedInsecureSkipVerify)
			}
		})
	}
}

// emptyPool removes the connections of pool and closes them, without the pool
// refilling itself.
func emptyPool(t *testing.T, pool *hostConnPool) {
	pool.mu.Lock()
	conns := pool.conns
	pool.conns = nil
	pool.mu.Unlock()
	require.NotEmpty(t, conns)
	for _, conn := range conns {
		conn.Close()
	}
}

// waitForFill waits until no fill of pool is running.
func waitForFill(t *testing.T, pool *hostConnPool) {
	require.Eventually(t, func() bool {
		pool.mu.RLock()
		defer pool.mu.RUnlock()
		return !pool.filling
	}, 5*time.Second, time.Millisecond)
}

func TestHostConnPoolMarksHostDownWhenItCannotReconnect(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	defer session.Close()

	hosts := session.ring.allHosts()
	require.Len(t, hosts, 1)
	host := hosts[0]
	// The host cannot be found by its connect address, as with a contact
	// point that is not looked up or an address translator.
	require.NotEqual(t, host.ConnectAddress().String(), host.nodeToNodeAddress().String())

	pool, ok := session.pool.getPool(host)
	require.True(t, ok)
	waitForFill(t, pool)

	// The host stops accepting connections after the pool lost them.
	srv.Stop()
	emptyPool(t, pool)
	pool.fill()

	assert.False(t, host.IsUp(), "host marked down")
	_, ok = session.pool.getPool(host)
	assert.False(t, ok, "pool of the host marked down")
}

// gatedHostDialer dials addr. Dials of the host it blocks wait until the test
// releases them, and fail with the error released, if any.
type gatedHostDialer struct {
	addr    string
	blocked atomic.Pointer[HostInfo]
	entered chan struct{}
	release chan error
}

func (d *gatedHostDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	if d.blocked.Load() == host {
		select {
		case d.entered <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case err := <-d.release:
			if err != nil {
				return nil, err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
	if err != nil {
		return nil, err
	}
	return &DialedHost{Conn: conn}, nil
}

// countingConvictionPolicy convicts a host on every failure, and counts them.
type countingConvictionPolicy struct {
	failures atomic.Int32
}

func (p *countingConvictionPolicy) AddFailure(error, *HostInfo) bool {
	p.failures.Add(1)
	return true
}

func (p *countingConvictionPolicy) Reset(*HostInfo) {}

type hostDownCounter struct {
	downs atomic.Int32
}

func (c *hostDownCounter) OnHostUp(HostUpEvent)     {}
func (c *hostDownCounter) OnHostDown(HostDownEvent) { c.downs.Add(1) }

// heldFill is a session whose only host's pool lost its connections and is
// reconnecting, with its dial held until the test releases it.
type heldFill struct {
	session    *Session
	dialer     *gatedHostDialer
	conviction *countingConvictionPolicy
	listener   *hostDownCounter
	host       *HostInfo
	pool       *hostConnPool
	done       chan struct{}
}

func startHeldFill(t *testing.T) *heldFill {
	srv := NewTestServer(t, defaultProto, context.Background())
	t.Cleanup(srv.Stop)

	f := &heldFill{
		dialer:     &gatedHostDialer{addr: srv.Address, entered: make(chan struct{}), release: make(chan error)},
		conviction: &countingConvictionPolicy{},
		listener:   &hostDownCounter{},
		done:       make(chan struct{}),
	}
	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	cluster.HostDialer = f.dialer
	cluster.ReconnectInterval = 0
	cluster.ConvictionPolicy = f.conviction
	cluster.Metadata.HostListener.HostStateChangeListener = f.listener
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	f.session = session

	hosts := session.ring.allHosts()
	require.Len(t, hosts, 1)
	f.host = hosts[0]
	var ok bool
	f.pool, ok = session.pool.getPool(f.host)
	require.True(t, ok)
	waitForFill(t, f.pool)

	emptyPool(t, f.pool)
	f.dialer.blocked.Store(f.host)
	go func() {
		defer close(f.done)
		f.pool.fill()
	}()
	<-f.dialer.entered
	return f
}

// A pool replaced while it reconnects, as when its node comes back at a new
// address under the same host ID, must leave the host and the pool that
// replaced it alone when its reconnection fails.
func TestHostConnPoolReplacedWhileReconnectingFails(t *testing.T) {
	f := startHeldFill(t)

	f.session.removeHost(f.host)
	moved := &HostInfo{
		hostId:           f.host.HostID(),
		connectAddress:   net.ParseIP("10.0.0.9"),
		broadcastAddress: net.ParseIP("10.0.0.9"),
		port:             f.host.Port(),
		version:          f.host.Version(),
	}
	_, exists := f.session.ring.addHostIfMissing(moved)
	require.False(t, exists)
	f.session.startPoolFill(moved)
	successor, ok := f.session.pool.getPool(moved)
	require.True(t, ok)
	require.NotSame(t, f.pool, successor)

	f.dialer.release <- &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	<-f.done

	pool, ok := f.session.pool.getPool(moved)
	assert.True(t, ok && pool == successor, "pool that replaced the reconnecting one is kept")
	assert.Zero(t, f.conviction.failures.Load(), "failures counted against the host")
	assert.Zero(t, f.listener.downs.Load(), "hosts reported down")
}

// A pool whose host is marked down while it reconnects must not mark the host
// up when its reconnection succeeds, because the host no longer has a pool.
func TestHostConnPoolRemovedWhileReconnectingConnects(t *testing.T) {
	f := startHeldFill(t)

	f.session.handleHostDown(f.host)
	require.False(t, f.host.IsUp())

	f.dialer.release <- nil
	<-f.done

	assert.False(t, f.host.IsUp(), "host marked up by a pool it no longer has")
	_, ok := f.session.pool.getPool(f.host)
	assert.False(t, ok, "pool of the host marked down")
}

func TestPolicyConnPoolOnlyThePoolOfAHostChangesIt(t *testing.T) {
	host := &HostInfo{hostId: "host", state: NodeDown}
	stale := &hostConnPool{host: host, closed: true}
	successor := &hostConnPool{host: host}
	p := &policyConnPool{hostConnPools: map[string]*hostConnPool{"host": successor}}

	assert.False(t, p.isCurrent(stale))
	assert.False(t, p.markHostUp(stale))
	assert.False(t, host.IsUp(), "host marked up by a pool it no longer has")
	assert.False(t, p.removePool(stale))
	assert.Same(t, successor, p.hostConnPools["host"])

	assert.True(t, p.isCurrent(successor))
	assert.True(t, p.markHostUp(successor))
	assert.True(t, host.IsUp())
	assert.True(t, p.removePool(successor))
	assert.Empty(t, p.hostConnPools)
	assert.False(t, p.markHostUp(successor))
}
