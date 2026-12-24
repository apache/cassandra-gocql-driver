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
	"sync"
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

func TestHostConnPoolPickAcrossRoundRobinCounterOverflow(t *testing.T) {
	pool := newBenchHostConnPool(newBenchConns(3))
	for _, pos := range []uint32{1<<31 - 2, 1<<32 - 2} {
		pool.pos = pos
		for i := 0; i < 4; i++ {
			assert.NotNil(t, benchPick(pool), "pick with the round-robin counter at %d", pool.pos)
		}
	}
}

// failingHostDialer fails the next failures dials with a temporary error.
type failingHostDialer struct {
	failures atomic.Int32
	attempts atomic.Int32
}

type temporaryDialError struct{}

func (temporaryDialError) Error() string   { return "temporary dial failure" }
func (temporaryDialError) Temporary() bool { return true }
func (temporaryDialError) Timeout() bool   { return false }

func (d *failingHostDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	d.attempts.Add(1)
	if d.failures.Add(-1) >= 0 {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: temporaryDialError{}}
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", host.HostnameAndPort())
	if err != nil {
		return nil, err
	}
	return &DialedHost{Conn: conn}, nil
}

type recordingReconnectionPolicy struct {
	maxRetries int

	mu      sync.Mutex
	retries []int
}

func (p *recordingReconnectionPolicy) GetInterval(retry int) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.retries = append(p.retries, retry)
	return time.Millisecond
}

func (p *recordingReconnectionPolicy) GetMaxRetries() int { return p.maxRetries }

func TestHostConnPoolConnectRetries(t *testing.T) {
	tests := []struct {
		name         string
		maxRetries   int
		failures     int32
		wantAttempts int32
		wantRetries  []int
		wantErr      bool
	}{
		{name: "connects without retries", maxRetries: 0, wantAttempts: 1},
		{name: "fails without retries", maxRetries: 0, failures: 1, wantAttempts: 1, wantErr: true},
		{name: "negative retries still attempt once", maxRetries: -1, wantAttempts: 1},
		{name: "connects on the last retry", maxRetries: 2, failures: 2, wantAttempts: 3, wantRetries: []int{0, 1}},
		{name: "fails after the last retry", maxRetries: 2, failures: 3, wantAttempts: 3, wantRetries: []int{0, 1}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := NewTestServer(t, defaultProto, context.Background())
			defer srv.Stop()

			dialer := &failingHostDialer{}
			policy := &recordingReconnectionPolicy{maxRetries: tt.maxRetries}
			cluster := testCluster(defaultProto, srv.Address)
			cluster.NumConns = 1
			cluster.HostDialer = dialer
			cluster.ReconnectionPolicy = policy
			session, err := cluster.CreateSession()
			require.NoError(t, err)
			defer session.Close()

			hosts := session.ring.allHosts()
			require.Len(t, hosts, 1)
			pool := newHostConnPool(session, hosts[0], hosts[0].Port(), 1, "", SingleSlotConnPolicy())
			defer pool.Close()

			dialer.failures.Store(tt.failures)
			dialer.attempts.Store(0)
			_, err = pool.connect(nil)

			assert.Equal(t, tt.wantAttempts, dialer.attempts.Load(), "connection attempts")
			policy.mu.Lock()
			assert.Equal(t, tt.wantRetries, policy.retries, "retries waited for")
			policy.mu.Unlock()
			if tt.wantErr {
				assert.Error(t, err)
				assert.Empty(t, pool.state.Load().all)
			} else {
				assert.NoError(t, err)
				assert.Len(t, pool.state.Load().all, 1)
			}
		})
	}
}

func TestExponentialReconnectionPolicyWaitsAsDocumented(t *testing.T) {
	// The package documentation's example: 1+2+4+8+15 = 30s of waiting.
	policy := &ExponentialReconnectionPolicy{MaxRetries: 5, InitialInterval: time.Second, MaxInterval: 15 * time.Second}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 15 * time.Second}
	for retries, interval := range want {
		// Intervals are jittered by up to half of InitialInterval either way.
		assert.InDelta(t, float64(interval), float64(policy.GetInterval(retries)), float64(time.Second/2),
			"wait after %d retries", retries)
	}
}

// closeErrConnReader fails to close, so closing its Conn reports the error to
// the Conn's error handler.
type closeErrConnReader struct{ net.Conn }

func (closeErrConnReader) Close() error              { return errors.New("close failed") }
func (closeErrConnReader) SetTimeout(time.Duration)  {}
func (closeErrConnReader) GetTimeout() time.Duration { return 0 }

func TestHostConnPoolAddConnToClosedPool(t *testing.T) {
	pool := newBenchHostConnPool(nil)
	pool.Close()
	conn := &Conn{r: closeErrConnReader{}, errorHandler: pool, cancel: func() {}}

	added := make(chan struct{})
	go func() {
		pool.addConn(conn)
		close(added)
	}()
	select {
	case <-added:
	case <-time.After(10 * time.Second):
		t.Fatal("adding a connection to a closed pool deadlocked")
	}
	assert.Empty(t, pool.state.Load().all, "a closed pool holds no connections")
}

// emptyPool removes the connections of pool and closes them, without the pool
// refilling itself.
func emptyPool(t *testing.T, pool *hostConnPool) {
	pool.mu.Lock()
	st := pool.state.Load()
	conns := append(st.edit().allConns(), st.edit().allSpares()...)
	e := st.edit()
	for _, conn := range conns {
		e.remove(conn)
	}
	pool.state.Store(e.state())
	pool.mu.Unlock()
	require.NotEmpty(t, conns)
	for _, conn := range conns {
		conn.Close()
	}
}

// waitForFill waits until no fill of pool is running.
func waitForFill(t *testing.T, pool *hostConnPool) {
	require.Eventually(t, func() bool { return !pool.filling.Load() }, 5*time.Second, time.Millisecond)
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
	// released is the last connection dialed after a release.
	released atomic.Pointer[net.Conn]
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
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", d.addr)
		if err != nil {
			return nil, err
		}
		d.released.Store(&conn)
		return &DialedHost{Conn: conn}, nil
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

// A connection established after its pool was closed must be closed.
func TestHostConnPoolClosesConnectionDialedAfterClose(t *testing.T) {
	f := startHeldFill(t)

	f.pool.Close()
	f.dialer.release <- nil
	<-f.done

	conn := f.dialer.released.Load()
	require.NotNil(t, conn)
	_, err := (*conn).Read(make([]byte, 1))
	assert.ErrorIs(t, err, net.ErrClosed, "connection dialed after the pool closed")
}

func TestPolicyConnPoolOnlyThePoolOfAHostChangesIt(t *testing.T) {
	host := &HostInfo{hostId: "host", state: NodeDown}
	stale := &hostConnPool{host: host}
	stale.state.Store(&hostPoolState{closed: true})
	successor := &hostConnPool{host: host}
	successor.state.Store(&hostPoolState{})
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

func TestHostConnPoolPickDoesNotStartFillWhileFilling(t *testing.T) {
	pool := newBenchHostConnPool(newBenchConns(1))
	st := *pool.state.Load()
	st.want = 2
	pool.state.Store(&st)
	pool.filling.Store(true)

	allocs := testing.AllocsPerRun(100, func() {
		if benchPick(pool) == nil {
			t.Fatal("no connection picked")
		}
	})
	assert.Zero(t, allocs, "Pick must not start a fill goroutine while a fill is running")
}

func TestHostConnPoolRefillsConnectionLostWhileFillStops(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 2
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	defer session.Close()

	pool, ok := session.pool.getPool(session.ring.allHosts()[0])
	require.True(t, ok)
	require.Eventually(t, func() bool { return pool.Size() == 2 }, 5*time.Second, time.Millisecond)
	waitForFill(t, pool)

	// A connection is lost while a fill is stopping, so its refill request
	// finds the fill still running.
	lost := pool.state.Load().all[0]
	var once sync.Once
	pool.testFillingStoppedHook = func() {
		once.Do(func() { lost.closeWithError(errors.New("connection lost")) })
	}
	pool.filling.Store(true)
	pool.fillingStopped(nil)

	assert.Eventually(t, func() bool { return pool.Size() == 2 }, 5*time.Second, time.Millisecond,
		"the lost connection is replaced: %s", pool)
}
