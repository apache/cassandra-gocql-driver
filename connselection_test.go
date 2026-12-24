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

package gocql

import (
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSlotPolicy lays out hosts by the TEST_SLOTS and TEST_SLOT options a
// server reports, and prefers the slot of a request's Murmur3 token modulo
// the number of slots.
type testSlotPolicy struct{}

func (testSlotPolicy) HostLayout(_ *HostInfo, supported map[string][]string) HostLayout {
	slots, ok := testOption(supported, "TEST_SLOTS")
	if !ok {
		return singleSlotLayout{}
	}
	return testSlotLayout{slots: slots}
}

type testSlotLayout struct {
	slots int
}

func (l testSlotLayout) Slots() int { return l.slots }

func (l testSlotLayout) SlotOf(supported map[string][]string) (int, bool) {
	if slots, ok := testOption(supported, "TEST_SLOTS"); !ok || slots != l.slots {
		return 0, false
	}
	return testOption(supported, "TEST_SLOT")
}

func (l testSlotLayout) PreferredSlot(req ConnRequest) (int, bool) {
	token, ok := req.Murmur3Token()
	if !ok {
		return 0, false
	}
	return int(uint64(token) % uint64(l.slots)), true
}

func testOption(supported map[string][]string, key string) (int, bool) {
	values := supported[key]
	if len(values) != 1 {
		return 0, false
	}
	n, err := strconv.Atoi(values[0])
	return n, err == nil
}

func testSlotOptions(slot, slots int) map[string][]string {
	return map[string][]string{
		"TEST_SLOT":  {strconv.Itoa(slot)},
		"TEST_SLOTS": {strconv.Itoa(slots)},
	}
}

func newTestSlotConn(slot, slots int) *Conn {
	return &Conn{supported: testSlotOptions(slot, slots), streams: streams.New(protoVersion4)}
}

func newTestSlotPool(size int, policy ConnSelectionPolicy) *hostConnPool {
	pool := &hostConnPool{
		host:   &HostInfo{hostId: "host"},
		size:   size,
		policy: policy,
		logger: nopLoggerSingleton,
	}
	pool.state.Store(&hostPoolState{want: 1})
	return pool
}

func TestHostConnPoolPlace(t *testing.T) {
	t.Run("first connection builds the layout", func(t *testing.T) {
		pool := newTestSlotPool(2, testSlotPolicy{})
		conn := newTestSlotConn(1, 4)

		filled, toClose := pool.place(conn)

		assert.True(t, filled)
		assert.Empty(t, toClose)
		st := pool.state.Load()
		assert.Len(t, st.slots, 4)
		assert.Equal(t, 1, st.perSlot, "ceil(NumConns/slots) connections per slot")
		assert.Equal(t, 4, st.want)
		assert.Equal(t, []*Conn{conn}, st.slots[1])
		assert.Equal(t, []*Conn{conn}, st.all)
	})

	t.Run("connections per slot round up", func(t *testing.T) {
		pool := newTestSlotPool(3, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 2))

		st := pool.state.Load()
		assert.Equal(t, 2, st.perSlot)
		assert.Equal(t, 4, st.want)
	})

	t.Run("default policy keeps one slot of NumConns connections", func(t *testing.T) {
		pool := newTestSlotPool(2, SingleSlotConnPolicy())
		first, second := newTestSlotConn(0, 4), newTestSlotConn(3, 4)

		pool.place(first)
		filled, toClose := pool.place(second)

		assert.True(t, filled)
		assert.Empty(t, toClose)
		st := pool.state.Load()
		assert.Len(t, st.slots, 1)
		assert.Equal(t, []*Conn{first, second}, st.slots[0])
	})

	t.Run("connection to a full slot is kept as a spare", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 2))
		spare := newTestSlotConn(0, 2)

		filled, toClose := pool.place(spare)

		assert.False(t, filled)
		assert.Empty(t, toClose)
		st := pool.state.Load()
		assert.Equal(t, []*Conn{spare}, st.spares[0])
		assert.Len(t, st.all, 1, "spares do not serve requests")
	})

	t.Run("spares are bounded", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 2))
		for i := 0; i < maxSparesPerSlot*2; i++ {
			_, toClose := pool.place(newTestSlotConn(0, 2))
			require.Empty(t, toClose)
		}
		extra := newTestSlotConn(0, 2)

		filled, toClose := pool.place(extra)

		assert.False(t, filled)
		assert.Equal(t, []*Conn{extra}, toClose)
		assert.Equal(t, maxSparesPerSlot*2, pool.state.Load().nSpares)
	})

	t.Run("spares are closed once every slot is full", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 2))
		spare := newTestSlotConn(0, 2)
		pool.place(spare)

		filled, toClose := pool.place(newTestSlotConn(1, 2))

		assert.True(t, filled)
		assert.Equal(t, []*Conn{spare}, toClose)
		st := pool.state.Load()
		assert.Zero(t, st.nSpares)
		assert.Len(t, st.all, 2)
	})

	t.Run("connection that does not fit rebuilds the layout", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		before := []*Conn{newTestSlotConn(1, 4), newTestSlotConn(3, 4)}
		for _, conn := range before {
			pool.place(conn)
		}
		// The server restarted with two slots. Connections made before the
		// restart report four, so they do not fit the new layout.
		conn := newTestSlotConn(0, 2)

		filled, toClose := pool.place(conn)

		assert.True(t, filled)
		assert.ElementsMatch(t, before, toClose)
		st := pool.state.Load()
		assert.Len(t, st.slots, 2)
		assert.Equal(t, 2, st.want)
		assert.Equal(t, []*Conn{conn}, st.all)
	})

	for _, tt := range []struct {
		name   string
		layout HostLayout
	}{
		{name: "no layout", layout: nil},
		{name: "no slots", layout: testSlotLayout{slots: 0}},
		{name: "too many slots", layout: testSlotLayout{slots: MaxHostLayoutSlots + 1}},
	} {
		t.Run("invalid layout falls back to a single slot: "+tt.name, func(t *testing.T) {
			pool := newTestSlotPool(2, testLayoutPolicy{layout: tt.layout})

			filled, toClose := pool.place(newTestSlotConn(0, 0))

			assert.True(t, filled)
			assert.Empty(t, toClose)
			assert.Len(t, pool.state.Load().slots, 1)
		})
	}

	t.Run("connection assigned to a slot out of range is closed", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 2))
		conn := newTestSlotConn(5, 2)

		filled, toClose := pool.place(conn)

		assert.False(t, filled)
		assert.Equal(t, []*Conn{conn}, toClose)
	})

	t.Run("closed pool closes the connection", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.Close()
		conn := newTestSlotConn(0, 2)

		filled, toClose := pool.place(conn)

		assert.False(t, filled)
		assert.Equal(t, []*Conn{conn}, toClose)
	})
}

type testLayoutPolicy struct {
	layout HostLayout
}

func (p testLayoutPolicy) HostLayout(*HostInfo, map[string][]string) HostLayout { return p.layout }

func TestHostConnPoolRemoveConn(t *testing.T) {
	t.Run("lost connection is replaced by a spare of its slot", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		lost, spare := newTestSlotConn(0, 3), newTestSlotConn(0, 3)
		pool.place(lost)
		pool.place(spare)
		pool.place(newTestSlotConn(1, 3))

		open, short := pool.removeConn(lost)

		assert.True(t, open)
		assert.True(t, short, "slot 2 is still empty")
		st := pool.state.Load()
		assert.Equal(t, []*Conn{spare}, st.slots[0])
		assert.Zero(t, st.nSpares)
		assert.Len(t, st.all, 2)
	})

	t.Run("lost connection leaves a full pool short", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		lost := newTestSlotConn(0, 2)
		pool.place(lost)
		pool.place(newTestSlotConn(1, 2))

		open, short := pool.removeConn(lost)

		assert.True(t, open)
		assert.True(t, short)
		assert.Empty(t, pool.state.Load().slots[0])
	})

	t.Run("lost spare is dropped", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		kept := newTestSlotConn(0, 3)
		pool.place(kept)
		spare := newTestSlotConn(0, 3)
		pool.place(spare)

		open, _ := pool.removeConn(spare)

		assert.True(t, open)
		st := pool.state.Load()
		assert.Zero(t, st.nSpares)
		assert.Equal(t, []*Conn{kept}, st.all)
	})

	t.Run("unknown connection", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		pool.place(newTestSlotConn(0, 1))

		open, short := pool.removeConn(newTestSlotConn(0, 1))

		assert.True(t, open)
		assert.False(t, short)
	})

	t.Run("closed pool", func(t *testing.T) {
		pool := newTestSlotPool(1, testSlotPolicy{})
		conn := newTestSlotConn(0, 1)
		pool.place(conn)
		pool.mu.Lock()
		pool.state.Store(&hostPoolState{closed: true})
		pool.mu.Unlock()

		open, _ := pool.removeConn(conn)

		assert.False(t, open)
	})
}

func exhaustStreams(conn *Conn) {
	for {
		if _, ok := conn.streams.GetStream(); !ok {
			return
		}
	}
}

func TestHostConnPoolPickPrefersSlot(t *testing.T) {
	pool := newTestSlotPool(1, testSlotPolicy{})
	conns := make([]*Conn, 4)
	for slot := range conns {
		conns[slot] = newTestSlotConn(slot, len(conns))
		pool.place(conns[slot])
	}
	iter := &tokenAwareHostIter{token: murmur3Token(6)}
	replica := &tokenSelectedHost{host: pool.host, iter: iter}

	assert.Same(t, conns[2], pool.Pick(replica, nil), "token 6 prefers slot 2 of 4")

	exhaustStreams(conns[2])
	picked := pool.Pick(replica, nil)
	assert.NotNil(t, picked, "a saturated preferred slot falls back to another connection")
	assert.NotSame(t, conns[2], picked)

	for _, conn := range conns {
		exhaustStreams(conn)
	}
	assert.Nil(t, pool.Pick(replica, nil), "no connection can take another request")
}

func TestHostConnPoolPickWithoutTokenUsesAnyConnection(t *testing.T) {
	pool := newTestSlotPool(1, testSlotPolicy{})
	for slot := 0; slot < 4; slot++ {
		pool.place(newTestSlotConn(slot, 4))
	}

	seen := make(map[*Conn]bool)
	for i := 0; i < 8; i++ {
		seen[pool.Pick(&selectedHost{}, nil)] = true
	}
	assert.Len(t, seen, 4, "requests without a preferred slot rotate over idle connections")
}

func TestHostConnPoolPickSingleSlotAllocatesNothing(t *testing.T) {
	pool := newBenchHostConnPool(newBenchConns(2))
	replica := &tokenSelectedHost{host: pool.host, iter: &tokenAwareHostIter{token: murmur3Token(6)}}

	allocs := testing.AllocsPerRun(100, func() {
		pool.Pick(replica, nil)
	})
	assert.Zero(t, allocs)
}

// newTestSlotSession connects a session to a server with slots slots. slotOf
// returns the slot of the server's n-th connection.
func newTestSlotSession(t *testing.T, slots, maxRetries int, slotOf func(n int, conn net.Conn) int, opts ...func(*ClusterConfig)) (*Session, *hostConnPool) {
	t.Helper()
	var accepted atomic.Int32
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		supported: func(conn net.Conn) map[string][]string {
			return testSlotOptions(slotOf(int(accepted.Add(1))-1, conn), slots)
		},
	}.newServer(t, context.Background())
	t.Cleanup(srv.Stop)

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	cluster.PoolConfig.ConnSelectionPolicy = testSlotPolicy{}
	cluster.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: maxRetries, Interval: time.Millisecond}
	for _, opt := range opts {
		opt(cluster)
	}
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)

	session.pool.mu.RLock()
	defer session.pool.mu.RUnlock()
	require.Len(t, session.pool.hostConnPools, 1)
	for _, pool := range session.pool.hostConnPools {
		return session, pool
	}
	return nil, nil
}

func slotsFilled(pool *hostConnPool) bool {
	st := pool.state.Load()
	if st.nSpares != 0 || len(st.all) != st.want {
		return false
	}
	for _, conns := range st.slots {
		if len(conns) != st.perSlot {
			return false
		}
	}
	return true
}

// TestHostConnPoolFillsEverySlot connects to a server that puts the first
// connections in slot 0 before spreading the others over all slots.
func TestHostConnPoolFillsEverySlot(t *testing.T) {
	const slots = 4
	session, pool := newTestSlotSession(t, slots, 10, func(n int, _ net.Conn) int {
		if n < 3 {
			return 0
		}
		return n % slots
	})

	assert.Eventually(t, func() bool { return slotsFilled(pool) }, 10*time.Second, time.Millisecond,
		"every slot gets a connection and spares are closed: %s", pool)
	assert.NoError(t, session.Query("void").Exec())
}

// TestHostConnPoolRetriesRoundsThatFillNoSlot connects to a server whose
// next connections all land in the slot that is already full, so whole fill
// rounds make no progress before the last slot is filled.
func TestHostConnPoolRetriesRoundsThatFillNoSlot(t *testing.T) {
	session, pool := newTestSlotSession(t, 2, 5, func(n int, _ net.Conn) int {
		if n < 4 {
			return 0
		}
		return 1
	})

	assert.Eventually(t, func() bool { return slotsFilled(pool) }, 10*time.Second, time.Millisecond,
		"the last slot is filled after unproductive rounds: %s", pool)
	assert.NoError(t, session.Query("void").Exec())
}

// TestHostConnPoolRebuildsLayoutOverLiveConnections connects to a server that
// reports 4 slots and then, as if restarted with fewer cores while the pool
// kept its connections, 2. The pool's next connection rebuilds the layout,
// the connections that no longer fit are closed, and the pool fills the new
// slots.
func TestHostConnPoolRebuildsLayoutOverLiveConnections(t *testing.T) {
	var accepted, slots atomic.Int32
	slots.Store(4)
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		supported: func(net.Conn) map[string][]string {
			n, s := int(accepted.Add(1))-1, int(slots.Load())
			return testSlotOptions(n%s, s)
		},
	}.newServer(t, context.Background())
	t.Cleanup(srv.Stop)

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	cluster.PoolConfig.ConnSelectionPolicy = testSlotPolicy{}
	cluster.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 10, Interval: time.Millisecond}
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	pool, ok := session.pool.getPool(session.ring.allHosts()[0])
	require.True(t, ok)
	require.Eventually(t, func() bool { return slotsFilled(pool) && len(pool.state.Load().slots) == 4 },
		10*time.Second, time.Millisecond, "the pool fills 4 slots: %s", pool)
	before := pool.state.Load().all
	old := make(map[*Conn]bool, len(before))
	for _, conn := range before {
		old[conn] = true
	}

	slots.Store(2)
	before[0].closeWithError(errors.New("connection lost"))

	assert.Eventually(t, func() bool { return slotsFilled(pool) && len(pool.state.Load().slots) == 2 },
		10*time.Second, time.Millisecond, "the pool fills the 2 slots of the rebuilt layout: %s", pool)
	for _, conn := range pool.state.Load().all {
		assert.Equal(t, []string{"2"}, conn.supported["TEST_SLOTS"], "connection of the rebuilt layout")
		assert.False(t, old[conn], "connection made before the layout was rebuilt")
	}
	for _, conn := range before {
		assert.True(t, conn.Closed(), "connection that does not fit the rebuilt layout is closed")
	}
	assert.NoError(t, session.Query("void").Exec())
}

// TestHostConnPoolGivesUpWhenNoSlotFills connects to a server that puts every
// connection in slot 0, so the second slot is never filled.
func TestHostConnPoolGivesUpWhenNoSlotFills(t *testing.T) {
	policy := &recordingReconnectionPolicy{maxRetries: 3}
	session, pool := newTestSlotSession(t, 2, 3, func(int, net.Conn) int { return 0 }, func(cluster *ClusterConfig) {
		cluster.ReconnectInterval = time.Hour
		cluster.ReconnectionPolicy = policy
	})

	assert.Eventually(t, func() bool { return pool.retryFillAt.Load() != 0 && !pool.filling.Load() },
		10*time.Second, time.Millisecond, "the fill gives up: %s", pool)
	policy.mu.Lock()
	assert.Equal(t, []int{0, 1, 2}, policy.retries, "retries waited for before the unproductive rounds")
	policy.mu.Unlock()

	st := pool.state.Load()
	assert.Len(t, st.all, 1)
	assert.Len(t, st.slots[0], 1)
	assert.Empty(t, st.slots[1])
	assert.LessOrEqual(t, st.nSpares, maxSparesPerSlot*2)

	assert.NoError(t, session.Query("void").Exec(), "the host stays usable through the connections it has")
	assert.False(t, pool.filling.Load(), "picks do not restart the fill before ReconnectInterval")
}

// hostStateCountingPolicy counts the times a session tells it that a host is
// up or down.
type hostStateCountingPolicy struct {
	HostSelectionPolicy
	ups   atomic.Int32
	downs atomic.Int32
}

func (p *hostStateCountingPolicy) HostUp(host *HostInfo) {
	p.ups.Add(1)
	p.HostSelectionPolicy.HostUp(host)
}

func (p *hostStateCountingPolicy) HostDown(host *HostInfo) {
	p.downs.Add(1)
	p.HostSelectionPolicy.HostDown(host)
}

// TestHostConnPoolMarksHostUpOnceItHoldsAConnection reconnects an empty pool
// to a server whose connections report a slot the host does not have, so the
// pool closes them instead of placing them.
func TestHostConnPoolMarksHostUpOnceItHoldsAConnection(t *testing.T) {
	const slots = 2

	// newEmptiedPool returns the pool of a session that connected to its
	// host and lost every connection, and whose server misplaces its next
	// misplaced connections.
	newEmptiedPool := func(t *testing.T, misplaced int32) (*hostStateCountingPolicy, *hostConnPool) {
		var toMisplace atomic.Int32
		policy := &hostStateCountingPolicy{HostSelectionPolicy: RoundRobinHostPolicy()}
		_, pool := newTestSlotSession(t, slots, 1, func(n int, _ net.Conn) int {
			if toMisplace.Add(-1) >= 0 {
				return slots
			}
			return n % slots
		}, func(cluster *ClusterConfig) {
			cluster.ReconnectInterval = 0
			cluster.PoolConfig.HostSelectionPolicy = policy
		})
		require.Eventually(t, func() bool {
			return slotsFilled(pool) && !pool.filling.Load() && policy.ups.Load() == 1
		}, 10*time.Second, time.Millisecond, "the pool fills its slots and marks the host up once: %s", pool)

		toMisplace.Store(misplaced)
		emptyPool(t, pool)
		return policy, pool
	}

	t.Run("no connection is placed", func(t *testing.T) {
		policy, pool := newEmptiedPool(t, math.MaxInt32)

		pool.fill()

		assert.Eventually(t, func() bool { return policy.downs.Load() == 1 }, 10*time.Second, time.Millisecond,
			"the host is marked down when the fill gives up: %s", pool)
		assert.EqualValues(t, 1, policy.ups.Load(), "a pool without connections does not mark its host up")
		assert.False(t, pool.host.IsUp())
	})

	t.Run("first connection is not placed", func(t *testing.T) {
		policy, pool := newEmptiedPool(t, 1)

		pool.fill()

		assert.Eventually(t, func() bool { return policy.ups.Load() == 2 }, 10*time.Second, time.Millisecond,
			"the host is marked up once a later connection is placed: %s", pool)
		assert.Zero(t, policy.downs.Load())
		assert.True(t, pool.host.IsUp())
	})
}

type keepHostUpPolicy struct{}

func (keepHostUpPolicy) AddFailure(error, *HostInfo) bool { return false }
func (keepHostUpPolicy) Reset(*HostInfo)                  {}

// refusingHostDialer counts its dials, and refuses them once refuse is set.
type refusingHostDialer struct {
	refuse atomic.Bool
	dials  atomic.Int32
}

func (d *refusingHostDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	d.dials.Add(1)
	if d.refuse.Load() {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", host.HostnameAndPort())
	if err != nil {
		return nil, err
	}
	return &DialedHost{Conn: conn}, nil
}

// TestHostConnPoolReconnectsEmptyPoolAfterGivingUp makes a pool give up on
// filling its slots, then lose every connection while its host refuses new
// ones and the conviction policy keeps the host up. Picks must keep
// reconnecting the empty pool.
func TestHostConnPoolReconnectsEmptyPoolAfterGivingUp(t *testing.T) {
	dialer := &refusingHostDialer{}
	_, pool := newTestSlotSession(t, 2, 1, func(int, net.Conn) int { return 0 }, func(cluster *ClusterConfig) {
		cluster.ReconnectInterval = 0
		cluster.ConvictionPolicy = keepHostUpPolicy{}
		cluster.HostDialer = dialer
	})
	require.Eventually(t, func() bool { return pool.retryFillAt.Load() == math.MaxInt64 && !pool.filling.Load() },
		10*time.Second, time.Millisecond, "the fill gives up: %s", pool)

	dialer.refuse.Store(true)
	st := pool.state.Load()
	for _, conn := range append(st.edit().allConns(), st.edit().allSpares()...) {
		conn.closeWithError(errors.New("connection lost"))
	}
	require.Eventually(t, func() bool {
		st := pool.state.Load()
		return len(st.all) == 0 && st.nSpares == 0 && !pool.filling.Load()
	}, 10*time.Second, time.Millisecond, "the pool loses its connections and fails to reconnect: %s", pool)

	dials := dialer.dials.Load()
	assert.Nil(t, pool.Pick(nil, nil))
	assert.Eventually(t, func() bool { return dialer.dials.Load() > dials }, 10*time.Second, time.Millisecond,
		"picking the empty pool reconnects it")
}

// tokenRecordingPolicy lays out hosts like testSlotPolicy, and records the
// tokens of the requests it is asked to prefer a slot for.
type tokenRecordingPolicy struct {
	mu     sync.Mutex
	tokens []int64
}

func (p *tokenRecordingPolicy) HostLayout(host *HostInfo, supported map[string][]string) HostLayout {
	slots, ok := testOption(supported, "TEST_SLOTS")
	if !ok {
		return singleSlotLayout{}
	}
	return tokenRecordingLayout{testSlotLayout: testSlotLayout{slots: slots}, policy: p}
}

type tokenRecordingLayout struct {
	testSlotLayout
	policy *tokenRecordingPolicy
}

func (l tokenRecordingLayout) PreferredSlot(req ConnRequest) (int, bool) {
	if token, ok := req.Murmur3Token(); ok {
		l.policy.mu.Lock()
		l.policy.tokens = append(l.policy.tokens, token)
		l.policy.mu.Unlock()
	}
	return l.testSlotLayout.PreferredSlot(req)
}

// TestQueryExecutorPassesRoutingTokenToConnSelection runs a query through a
// session whose TokenAwareHostPolicy chooses the host by the query's routing
// key, and checks that the host's layout gets the key's token.
func TestQueryExecutorPassesRoutingTokenToConnSelection(t *testing.T) {
	var accepted atomic.Int32
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		supported: func(net.Conn) map[string][]string {
			return testSlotOptions(int(accepted.Add(1)-1)%2, 2)
		},
	}.newServer(t, context.Background())
	t.Cleanup(srv.Stop)

	connPolicy := &tokenRecordingPolicy{}
	hostPolicy := TokenAwareHostPolicy(RoundRobinHostPolicy())
	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 2
	cluster.PoolConfig.HostSelectionPolicy = hostPolicy
	cluster.PoolConfig.ConnSelectionPolicy = connPolicy
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	pool, ok := session.pool.getPool(session.ring.allHosts()[0])
	require.True(t, ok)
	require.Eventually(t, func() bool { return slotsFilled(pool) }, 10*time.Second, time.Millisecond,
		"every slot is filled: %s", pool)

	// Without a control connection the session knows no tokens or schema, so
	// give the host a token and the policy the partitioner.
	host := session.ring.allHosts()[0]
	host.mu.Lock()
	host.tokens = []string{"0"}
	host.mu.Unlock()
	tokenAware := hostPolicy.(*tokenAwareHostPolicy)
	tokenAware.getSchemaMeta = func() *schemaMeta { return &schemaMeta{} }
	tokenAware.SetPartitioner("Murmur3Partitioner")

	key := []byte("routing-key")
	require.NoError(t, session.Query("void").RoutingKey(key).Exec())

	want := int64(murmur3Partitioner{}.Hash(key).(murmur3Token))
	connPolicy.mu.Lock()
	defer connPolicy.mu.Unlock()
	assert.Equal(t, []int64{want}, connPolicy.tokens, "tokens the host's layout was asked to prefer a slot for")
}

// testTargetedDialer records the slot each targeted connection was dialed for,
// by local port, so that a test server can honor it.
type testTargetedDialer struct {
	// reportTargeted is reported as DialedHost.Targeted for targeted dials.
	reportTargeted bool

	// targetedAddr, when set, is where targeted connections are dialed
	// instead of the host.
	targetedAddr string

	targets       sync.Map // local port -> slot
	plainDials    atomic.Int32
	targetedDials atomic.Int32

	mu sync.Mutex
	// supported holds the DialTarget.Supported of every targeted dial.
	supported []map[string][]string
}

func (d *testTargetedDialer) DialHost(ctx context.Context, host *HostInfo) (*DialedHost, error) {
	d.plainDials.Add(1)
	return d.dial(ctx, host, nil)
}

func (d *testTargetedDialer) DialHostTarget(ctx context.Context, host *HostInfo, target DialTarget) (*DialedHost, error) {
	d.targetedDials.Add(1)
	d.mu.Lock()
	d.supported = append(d.supported, target.Supported)
	d.mu.Unlock()
	return d.dial(ctx, host, &target)
}

func (d *testTargetedDialer) dial(ctx context.Context, host *HostInfo, target *DialTarget) (*DialedHost, error) {
	addr := host.ConnectAddressAndPort()
	if target != nil && d.targetedAddr != "" {
		addr = d.targetedAddr
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if target != nil {
		d.targets.Store(conn.LocalAddr().(*net.TCPAddr).Port, target.Slot)
	}
	return &DialedHost{Conn: conn, Targeted: target != nil && d.reportTargeted}, nil
}

// targetedSlot returns the slot a server connection was targeted at.
func (d *testTargetedDialer) targetedSlot(conn net.Conn) (int, bool) {
	slot, ok := d.targets.Load(conn.RemoteAddr().(*net.TCPAddr).Port)
	if !ok {
		return 0, false
	}
	return slot.(int), true
}

func withHostDialer(dialer HostDialer) func(*ClusterConfig) {
	return func(cluster *ClusterConfig) { cluster.HostDialer = dialer }
}

// TestHostConnPoolTargetsMissingSlots connects to a server that puts untargeted
// connections in slot 0 and targeted ones in the slot they target.
func TestHostConnPoolTargetsMissingSlots(t *testing.T) {
	const slots = 4
	dialer := &testTargetedDialer{reportTargeted: true}
	_, pool := newTestSlotSession(t, slots, 3, func(_ int, conn net.Conn) int {
		slot, _ := dialer.targetedSlot(conn)
		return slot
	}, withHostDialer(dialer))

	assert.Eventually(t, func() bool { return slotsFilled(pool) }, 10*time.Second, time.Millisecond,
		"every slot is filled: %s", pool)
	assert.Equal(t, int32(1), dialer.plainDials.Load(), "only the first connection is untargeted")
	assert.Equal(t, int32(slots-1), dialer.targetedDials.Load(), "one targeted connection per missing slot")
	assert.Zero(t, pool.untargetedUntil.Load())
}

// TestHostConnPoolStopsTargetingAfterMiss connects through a dialer that
// reports its connections as targeted to a server that ignores the targets, as
// when NAT rewrites source ports.
func TestHostConnPoolStopsTargetingAfterMiss(t *testing.T) {
	dialer := &testTargetedDialer{reportTargeted: true}
	_, pool := newTestSlotSession(t, 2, 3, func(int, net.Conn) int { return 0 }, withHostDialer(dialer),
		func(cluster *ClusterConfig) { cluster.ReconnectInterval = time.Hour })

	assert.Eventually(t, func() bool { return pool.retryFillAt.Load() != 0 && !pool.filling.Load() },
		10*time.Second, time.Millisecond, "the fill gives up: %s", pool)
	assert.Greater(t, pool.untargetedUntil.Load(), time.Now().UnixNano(), "targeting is cooling down")
	assert.Equal(t, int32(1), dialer.targetedDials.Load(), "the first miss stops targeting")
	assert.Greater(t, dialer.plainDials.Load(), int32(1), "later connections are untargeted")
}

// TestHostConnPoolKeepsTargetingAfterUntargetedFallback connects through a
// dialer that falls back to untargeted connections.
func TestHostConnPoolKeepsTargetingAfterUntargetedFallback(t *testing.T) {
	dialer := &testTargetedDialer{reportTargeted: false}
	_, pool := newTestSlotSession(t, 2, 3, func(int, net.Conn) int { return 0 }, withHostDialer(dialer),
		func(cluster *ClusterConfig) { cluster.ReconnectInterval = time.Hour })

	assert.Eventually(t, func() bool { return pool.retryFillAt.Load() != 0 && !pool.filling.Load() },
		10*time.Second, time.Millisecond, "the fill gives up: %s", pool)
	assert.Zero(t, pool.untargetedUntil.Load(), "untargeted connections do not count as misses")
	assert.Greater(t, dialer.targetedDials.Load(), int32(1), "every round targets the missing slot")
}

// TestHostConnPoolTargetsWithNewestOptions connects to a server that comes
// back with the same slots but a different TEST_PORT option, as a node
// restarted with new settings does. Targeted dials must carry the options of
// the newest connection.
func TestHostConnPoolTargetsWithNewestOptions(t *testing.T) {
	const slots = 4
	dialer := &testTargetedDialer{reportTargeted: true}
	var testPort atomic.Int32
	testPort.Store(1)
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		supported: func(conn net.Conn) map[string][]string {
			slot, _ := dialer.targetedSlot(conn)
			options := testSlotOptions(slot, slots)
			options["TEST_PORT"] = []string{strconv.Itoa(int(testPort.Load()))}
			return options
		},
	}.newServer(t, context.Background())
	t.Cleanup(srv.Stop)

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	cluster.PoolConfig.ConnSelectionPolicy = testSlotPolicy{}
	cluster.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 10, Interval: time.Millisecond}
	cluster.HostDialer = dialer
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	t.Cleanup(session.Close)
	pool, ok := session.pool.getPool(session.ring.allHosts()[0])
	require.True(t, ok)
	require.Eventually(t, func() bool { return slotsFilled(pool) }, 10*time.Second, time.Millisecond,
		"every slot is filled: %s", pool)

	testPort.Store(2)
	for _, conn := range pool.state.Load().all {
		conn.closeWithError(errors.New("connection lost"))
	}
	require.Eventually(t, func() bool {
		if !slotsFilled(pool) {
			return false
		}
		for _, conn := range pool.state.Load().all {
			if conn.supported["TEST_PORT"][0] != "2" {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond, "the pool reconnects every slot: %s", pool)

	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	last := dialer.supported[len(dialer.supported)-1]
	assert.Equal(t, []string{"2"}, last["TEST_PORT"], "the last targeted dial carries the newest options")
}

// TestHostConnPoolStopsTargetingWhenTargetedHandshakeFails connects through a
// dialer whose targeted connections reach a port that closes them before the
// CQL handshake.
func TestHostConnPoolStopsTargetingWhenTargetedHandshakeFails(t *testing.T) {
	sink, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { sink.Close() })
	go func() {
		for {
			conn, err := sink.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	dialer := &testTargetedDialer{reportTargeted: true, targetedAddr: sink.Addr().String()}
	_, pool := newTestSlotSession(t, 2, 3, func(int, net.Conn) int { return 0 }, withHostDialer(dialer),
		func(cluster *ClusterConfig) { cluster.ReconnectInterval = time.Hour })

	assert.Eventually(t, func() bool { return pool.retryFillAt.Load() != 0 && !pool.filling.Load() },
		10*time.Second, time.Millisecond, "the fill gives up on the slot untargeted connections do not reach: %s", pool)
	assert.Greater(t, pool.untargetedUntil.Load(), time.Now().UnixNano(), "targeting is cooling down")
	assert.Equal(t, int32(1), dialer.targetedDials.Load(), "the first failed handshake stops targeting")
	assert.Greater(t, dialer.plainDials.Load(), int32(1), "the failed connection is replaced by an untargeted one")
}
