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
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/ioutil"
	"math"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// interface to implement to receive the host information
type SetHosts interface {
	SetHosts(hosts []*HostInfo)
}

// interface to implement to receive the partitioner value
type SetPartitioner interface {
	SetPartitioner(partitioner string)
}

func setupTLSConfig(sslOpts *SslOptions) (*tls.Config, error) {
	//  Config.InsecureSkipVerify | EnableHostVerification | Result
	//  Config is nil             | true                   | verify host
	//  Config is nil             | false                  | do not verify host
	//  false                     | false                  | verify host
	//  true                      | false                  | do not verify host
	//  false                     | true                   | verify host
	//  true                      | true                   | verify host
	var tlsConfig *tls.Config
	if sslOpts.Config == nil {
		tlsConfig = &tls.Config{
			InsecureSkipVerify: !sslOpts.EnableHostVerification,
		}
	} else {
		// use clone to avoid race.
		tlsConfig = sslOpts.Config.Clone()
	}

	if tlsConfig.InsecureSkipVerify && sslOpts.EnableHostVerification {
		tlsConfig.InsecureSkipVerify = false
	}

	// ca cert is optional
	if sslOpts.CaPath != "" {
		if tlsConfig.RootCAs == nil {
			tlsConfig.RootCAs = x509.NewCertPool()
		}

		pem, err := ioutil.ReadFile(sslOpts.CaPath)
		if err != nil {
			return nil, fmt.Errorf("connectionpool: unable to open CA certs: %v", err)
		}

		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("connectionpool: failed parsing or CA certs")
		}
	}

	if sslOpts.CertPath != "" || sslOpts.KeyPath != "" {
		mycert, err := tls.LoadX509KeyPair(sslOpts.CertPath, sslOpts.KeyPath)
		if err != nil {
			return nil, fmt.Errorf("connectionpool: unable to load X509 key pair: %v", err)
		}
		tlsConfig.Certificates = append(tlsConfig.Certificates, mycert)
	}

	return tlsConfig, nil
}

type policyConnPool struct {
	session *Session

	port       int
	numConns   int
	keyspace   string
	connPolicy ConnSelectionPolicy

	mu            sync.RWMutex
	hostConnPools map[string]*hostConnPool
}

func connConfig(cfg *ClusterConfig) (*ConnConfig, error) {
	var (
		err        error
		hostDialer HostDialer
	)

	hostDialer = cfg.HostDialer
	if hostDialer == nil {
		var tlsConfig *tls.Config

		// TODO(zariel): move tls config setup into session init.
		if cfg.SslOpts != nil {
			tlsConfig, err = setupTLSConfig(cfg.SslOpts)
			if err != nil {
				return nil, err
			}
		}

		dialer := cfg.Dialer
		if dialer == nil {
			d := &net.Dialer{
				Timeout: cfg.ConnectTimeout,
			}
			if cfg.SocketKeepalive > 0 {
				d.KeepAlive = cfg.SocketKeepalive
			}
			dialer = d
		}

		hostDialer = &defaultHostDialer{
			dialer:    dialer,
			tlsConfig: tlsConfig,
		}
	}

	return &ConnConfig{
		ProtoVersion:   cfg.ProtoVersion,
		CQLVersion:     cfg.CQLVersion,
		Timeout:        cfg.Timeout,
		WriteTimeout:   cfg.WriteTimeout,
		ConnectTimeout: cfg.ConnectTimeout,
		Dialer:         cfg.Dialer,
		HostDialer:     hostDialer,
		Compressor:     cfg.Compressor,
		Authenticator:  cfg.Authenticator,
		AuthProvider:   cfg.AuthProvider,
		Keepalive:      cfg.SocketKeepalive,
		Logger:         cfg.Logger,
	}, nil
}

func newPolicyConnPool(session *Session) *policyConnPool {
	// create the pool
	pool := &policyConnPool{
		session:       session,
		port:          session.cfg.Port,
		numConns:      session.cfg.NumConns,
		keyspace:      session.cfg.Keyspace,
		connPolicy:    session.cfg.PoolConfig.ConnSelectionPolicy,
		hostConnPools: map[string]*hostConnPool{},
	}

	return pool
}

func (p *policyConnPool) Size() int {
	p.mu.RLock()
	count := 0
	for _, pool := range p.hostConnPools {
		count += pool.Size()
	}
	p.mu.RUnlock()

	return count
}

func (p *policyConnPool) getPool(host *HostInfo) (pool *hostConnPool, ok bool) {
	hostID := host.HostID()
	p.mu.RLock()
	pool, ok = p.hostConnPools[hostID]
	p.mu.RUnlock()
	return
}

func (p *policyConnPool) getPoolByHostID(hostID string) (pool *hostConnPool, ok bool) {
	p.mu.RLock()
	pool, ok = p.hostConnPools[hostID]
	p.mu.RUnlock()
	return
}

func (p *policyConnPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	// close the pools
	for addr, pool := range p.hostConnPools {
		delete(p.hostConnPools, addr)
		pool.Close()
	}
}

func (p *policyConnPool) addHost(host *HostInfo) {
	hostID := host.HostID()
	p.mu.Lock()
	pool, ok := p.hostConnPools[hostID]
	if !ok {
		pool = newHostConnPool(
			p.session,
			host,
			host.Port(), // TODO: if port == 0 use pool.port?
			p.numConns,
			p.keyspace,
			p.connPolicy,
		)

		p.hostConnPools[hostID] = pool
	}
	p.mu.Unlock()

	pool.fill()
}

func (p *policyConnPool) removeHost(hostID string) {
	p.mu.Lock()
	pool, ok := p.hostConnPools[hostID]
	if !ok {
		p.mu.Unlock()
		return
	}

	delete(p.hostConnPools, hostID)
	p.mu.Unlock()

	go pool.Close()
}

// isCurrent reports whether pool is the pool of its host, rather than one that
// was closed or replaced.
func (p *policyConnPool) isCurrent(pool *hostConnPool) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.hostConnPools[pool.host.HostID()] == pool
}

// markHostUp marks the host of pool up if pool is the pool of its host, and
// reports whether it is. Pools are removed under the lock held here, so a
// pool that its host has lost does not mark the host up.
func (p *policyConnPool) markHostUp(pool *hostConnPool) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.hostConnPools[pool.host.HostID()] != pool {
		return false
	}
	pool.host.setState(NodeUp)
	return true
}

// removePool removes and closes pool if it is the pool of its host, and
// reports whether it was.
func (p *policyConnPool) removePool(pool *hostConnPool) bool {
	hostID := pool.host.HostID()
	p.mu.Lock()
	if p.hostConnPools[hostID] != pool {
		p.mu.Unlock()
		return false
	}
	delete(p.hostConnPools, hostID)
	p.mu.Unlock()

	go pool.Close()
	return true
}

// hostConnPool is a connection pool for a single host.
//
// The pool organizes its connections by the HostLayout that its
// ConnSelectionPolicy returns for the host. The layout is built from the
// SUPPORTED options of the first connection, so an empty pool makes one
// connection before it knows how many it needs.
type hostConnPool struct {
	session  *Session
	host     *HostInfo
	port     int
	size     int
	keyspace string
	policy   ConnSelectionPolicy

	// mu serializes changes to state; readers load state without locking.
	// Connections must not be closed while mu is held: closing a connection can
	// call HandleError, which takes mu.
	mu    sync.Mutex
	state atomic.Pointer[hostPoolState]
	// filling is set by the single goroutine allowed to fill the pool and
	// cleared by fillingStopped.
	filling atomic.Bool
	// retryFillAt is the time, in Unix nanoseconds, before which picks do not
	// restart a fill that gave up on filling the pool's slots. It is zero when
	// the last fill did not give up.
	retryFillAt atomic.Int64
	// untargetedUntil is the time, in Unix nanoseconds, until which the pool
	// does not target new connections at slots, because a targeted connection
	// landed in another slot.
	untargetedUntil atomic.Int64

	pos    uint32
	logger StructuredLogger

	// testFillingStoppedHook is called by fillingStopped before it clears
	// filling.
	testFillingStoppedHook func()
}

// hostPoolState is an immutable snapshot of a pool's connections. Every change
// publishes a new snapshot, so picking a connection takes no lock.
type hostPoolState struct {
	// layout is nil until the pool's first connection is established.
	layout HostLayout
	// supported holds the SUPPORTED options of the newest connection that fits
	// the layout.
	supported map[string][]string
	perSlot   int
	// want is the number of connections the pool is filled to.
	want  int
	slots [][]*Conn
	all   []*Conn
	// spares holds, by slot, connections established while their slot was
	// full. They are closed once every slot is full.
	spares  [][]*Conn
	nSpares int
	closed  bool
}

// maxSparesPerSlot bounds the spares a pool holds, in multiples of its number
// of slots. A server that assigns new connections to its least connected slot
// fills the remaining slots sooner while spares are held.
const maxSparesPerSlot = 2

// targetMissCooldown is how long a pool stops targeting new connections at
// slots after a targeted connection landed in another slot or failed its
// handshake.
const targetMissCooldown = 5 * time.Minute

// errSlotsNotFilled is returned by a fill that gave up because every new
// connection landed in a slot that was already full.
var errSlotsNotFilled = errors.New("gocql: new connections kept landing in connection slots that were already full")

func (h *hostConnPool) String() string {
	st := h.state.Load()
	return fmt.Sprintf("[filling=%v closed=%v conns=%v spares=%v slots=%v size=%v host=%v]",
		h.filling.Load(), st.closed, len(st.all), st.nSpares, len(st.slots), h.size, h.host)
}

func newHostConnPool(session *Session, host *HostInfo, port, size int,
	keyspace string, policy ConnSelectionPolicy) *hostConnPool {

	pool := &hostConnPool{
		session:  session,
		host:     host,
		port:     port,
		size:     size,
		keyspace: keyspace,
		policy:   policy,
		logger:   session.logger,
	}
	// Until a layout is known, the pool wants the one connection it is built from.
	initial := &hostPoolState{}
	if size > 0 {
		initial.want = 1
	}
	pool.state.Store(initial)

	// the pool is not filled or connected
	return pool
}

// Pick a connection from this connection pool for a request to the host chosen
// as selected.
func (pool *hostConnPool) Pick(selected SelectedHost, stmt ExecutableStatement) *Conn {
	st := pool.pickable()
	if st == nil {
		return nil
	}

	// With a single slot, the preferred slot's connections are all of them.
	if len(st.slots) > 1 {
		if slot, ok := st.layout.PreferredSlot(newConnRequest(selected, stmt)); ok && slot >= 0 && slot < len(st.slots) {
			if conn := pool.leastBusy(st.slots[slot]); conn != nil {
				return conn
			}
		}
	}
	return pool.leastBusy(st.all)
}

// pickAny picks the least busy connection, for requests the driver makes on
// its own behalf.
func (pool *hostConnPool) pickAny() *Conn {
	st := pool.pickable()
	if st == nil {
		return nil
	}
	return pool.leastBusy(st.all)
}

// pickable returns the pool's state if it has connections to pick from, and
// requests a fill if it has fewer than it wants.
func (pool *hostConnPool) pickable() *hostPoolState {
	st := pool.state.Load()
	if st.closed {
		return nil
	}

	size := len(st.all)
	if size < st.want {
		if retryAt := pool.retryFillAt.Load(); retryAt == 0 || time.Now().UnixNano() >= retryAt {
			pool.requestFill()
		}

		if size == 0 {
			return nil
		}
	}
	return st
}

// leastBusy returns the connection with the most available streams, or nil if
// none has any.
func (pool *hostConnPool) leastBusy(conns []*Conn) *Conn {
	size := len(conns)
	if size == 0 {
		return nil
	}

	// Reduce in uint32: on 32-bit platforms the counter overflows int.
	start := int(atomic.AddUint32(&pool.pos, 1) % uint32(size))

	var (
		leastBusyConn    *Conn
		streamsAvailable int
	)

	// find the conn which has the most available streams, this is racy
	for i := 0; i < size; i++ {
		conn := conns[(start+i)%size]
		if streams := conn.AvailableStreams(); streams > streamsAvailable {
			leastBusyConn = conn
			streamsAvailable = streams
		}
	}

	return leastBusyConn
}

// Size returns the number of connections currently active in the pool
func (pool *hostConnPool) Size() int {
	return len(pool.state.Load().all)
}

// Close the connection pool
func (pool *hostConnPool) Close() {
	pool.mu.Lock()
	st := pool.state.Load()
	if st.closed {
		pool.mu.Unlock()
		return
	}
	pool.state.Store(&hostPoolState{closed: true})
	pool.mu.Unlock()

	closeConns(st.all)
	for _, spares := range st.spares {
		closeConns(spares)
	}
}

func closeConns(conns []*Conn) {
	for _, conn := range conns {
		conn.Close()
	}
}

// fill establishes the pool's missing connections. When the pool is empty the
// first connection is made synchronously, so a caller such as addHost returns
// once the host is usable; the remaining connections are made in the background.
func (pool *hostConnPool) fill() {
	if !pool.filling.CompareAndSwap(false, true) {
		return
	}
	pool.runFill()
}

// requestFill fills the pool in the background unless a fill is already in
// progress. It is called for every pick from an under-filled pool, so it must not
// start a goroutine while a fill is running.
func (pool *hostConnPool) requestFill() {
	if pool.filling.CompareAndSwap(false, true) {
		go pool.runFill()
	}
}

// runFill must only be called by the goroutine that set pool.filling. The flag
// is cleared by fillingStopped, or here when there is nothing to fill.
func (pool *hostConnPool) runFill() {
	st := pool.state.Load()
	startCount := len(st.all)
	if st.closed || startCount >= st.want {
		pool.filling.Store(false)
		return
	}

	// fill only the first connection synchronously
	hostMarkedUp := false
	if startCount == 0 {
		placed, err := pool.connect(nil)
		pool.logConnectErr(err)

		if err != nil {
			// probably unreachable host
			pool.fillingStopped(err)
			return
		}
		// A connection that its layout rejected was closed, and the pool
		// is still empty.
		if placed {
			pool.session.handlePoolConnected(pool)
			hostMarkedUp = true
		}
	}

	// fill the rest of the pool asynchronously
	go func() {
		err := pool.fillSlots()

		// mark the end of filling
		pool.fillingStopped(err)

		if hostMarkedUp {
			return
		}
		// A pool that had connections marks its host up once it is full
		// again, and one that was empty once it holds a connection.
		if (err == nil || startCount == 0) && pool.Size() > 0 {
			pool.session.handlePoolConnected(pool)
		}
	}()
}

// fillSlots connects until the pool has the connections it wants. The server
// decides which slot a new connection lands in, so a round of connections can
// leave slots empty; rounds that fill no slot at all are retried as configured
// by the reconnection policy before the fill gives up.
func (pool *hostConnPool) fillSlots() error {
	reconnectionPolicy := pool.session.cfg.ReconnectionPolicy
	for unproductive := 0; ; {
		st := pool.state.Load()
		if st.closed || len(st.all) >= st.want {
			return nil
		}

		filled, err := pool.connectMany(pool.dialTargets(st))
		if err != nil {
			return err
		}
		if filled > 0 {
			unproductive = 0
			continue
		}

		if unproductive >= reconnectionPolicy.GetMaxRetries() {
			return errSlotsNotFilled
		}
		timer := time.NewTimer(reconnectionPolicy.GetInterval(unproductive))
		unproductive++
		select {
		case <-timer.C:
		case <-pool.session.ctx.Done():
			timer.Stop()
			return nil
		}
	}
}

func (pool *hostConnPool) logConnectErr(err error) {
	if opErr, ok := err.(*net.OpError); ok && (opErr.Op == "dial" || opErr.Op == "read") {
		// connection refused
		// these are typical during a node outage so avoid log spam.
		pool.logger.Debug("Pool unable to establish a connection to host.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()), NewLogFieldError("err", err))
	} else if err != nil {
		// unexpected error
		pool.logger.Debug("Pool failed to connect to host due to error.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()), NewLogFieldError("err", err))
	}
}

// transition back to a not-filling state.
func (pool *hostConnPool) fillingStopped(err error) {
	if err != nil {
		pool.logger.Warning("Connection pool filling failed.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()), NewLogFieldError("err", err))
		// wait for some time to avoid back-to-back filling
		// this provides some time between failed attempts
		// to fill the pool for the host to recover
		time.Sleep(time.Duration(rand.Int31n(100)+31) * time.Millisecond)
	}

	if errors.Is(err, errSlotsNotFilled) {
		// Untargeted connections cannot be expected to fill the remaining
		// slots any sooner, so leave the pool short until the host would be
		// reconnected if it were down. A lost connection still refills it.
		retryAt := int64(math.MaxInt64)
		if interval := pool.session.cfg.ReconnectInterval; interval > 0 {
			retryAt = time.Now().Add(interval).UnixNano()
		}
		pool.retryFillAt.Store(retryAt)
	} else {
		pool.retryFillAt.Store(0)
	}

	if pool.testFillingStoppedHook != nil {
		pool.testFillingStoppedHook()
	}
	// Clear filling before reading the pool: a connection lost earlier, whose
	// refill request this fill absorbed, is then counted below, and one lost
	// later starts a fill of its own.
	pool.filling.Store(false)
	st := pool.state.Load()
	count := len(st.all)
	host := pool.host

	// if we errored and the size is now zero, make sure the host is marked as down
	// see https://github.com/apache/cassandra-gocql-driver/issues/1614
	pool.logger.Debug("Logging number of connections of pool after filling stopped.",
		NewLogFieldIP("host_addr", host.ConnectAddress()), NewLogFieldString("host_id", host.HostID()), NewLogFieldInt("count", count))
	if err != nil && count == 0 {
		pool.session.handlePoolDown(pool, err)
	}

	// A connection lost while this fill was running had its refill request
	// absorbed by this fill, so pick it up now. Failed fills are retried by the
	// next pick instead, after the back-off above.
	if err == nil && !st.closed && count < st.want {
		pool.requestFill()
	}
}

// dialTargets returns one entry for every connection st is missing. The
// entries target the slots the connections are missing from when the host's
// dialer can target them, and are nil otherwise.
func (pool *hostConnPool) dialTargets(st *hostPoolState) []*DialTarget {
	_, targetedDialer := pool.session.connCfg.HostDialer.(TargetedHostDialer)
	target := targetedDialer && len(st.slots) > 1 && time.Now().UnixNano() >= pool.untargetedUntil.Load()

	var targets []*DialTarget
	for slot, conns := range st.slots {
		for i := len(conns); i < st.perSlot; i++ {
			if !target {
				targets = append(targets, nil)
				continue
			}
			targets = append(targets, &DialTarget{Slot: slot, Slots: len(st.slots), Supported: st.supported})
		}
	}
	return targets
}

// connectMany creates a connection for each target concurrently. It returns
// how many of them filled a slot, and an error if any of them failed.
func (pool *hostConnPool) connectMany(targets []*DialTarget) (int, error) {
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		filled     int
		connectErr error
	)
	wg.Add(len(targets))
	for _, target := range targets {
		go func(target *DialTarget) {
			defer wg.Done()
			ok, err := pool.connect(target)
			pool.logConnectErr(err)

			mu.Lock()
			defer mu.Unlock()
			if ok {
				filled++
			}
			if err != nil {
				connectErr = err
			}
		}(target)
	}
	// wait for all connections are done
	wg.Wait()

	return filled, connectErr
}

// connect creates a new connection to the host, for target if it is not nil,
// and adds it to the pool. It reports whether the connection filled a slot.
func (pool *hostConnPool) connect(target *DialTarget) (filled bool, err error) {
	// TODO: provide a more robust connection retry mechanism, we should also
	// be able to detect hosts that come up by trying to connect to downed ones.
	// try to connect
	var conn *Conn
	reconnectionPolicy := pool.session.cfg.ReconnectionPolicy
	for retries := 0; ; retries++ {
		conn, err = pool.session.connect(pool.session.ctx, pool.host, pool, target)
		var handshakeErr *targetedHandshakeError
		if errors.As(err, &handshakeErr) {
			// Targeted connections reach something that does not complete
			// the handshake, so stop targeting and connect untargeted at once.
			pool.targetedHandshakeFailed(handshakeErr.err)
			target = nil
			conn, err = pool.session.connect(pool.session.ctx, pool.host, pool, nil)
		}
		if err == nil {
			break
		}
		if opErr, isOpErr := err.(*net.OpError); isOpErr {
			// if the error is not a temporary error (ex: network unreachable) don't
			//  retry
			if !opErr.Temporary() {
				return false, err
			}
		}
		if retries >= reconnectionPolicy.GetMaxRetries() {
			return false, err
		}
		pool.logger.Warning("Pool failed to connect to host. Reconnecting according to the reconnection policy.",
			NewLogFieldIP("host", pool.host.ConnectAddress()),
			NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldError("err", err),
			NewLogFieldString("reconnectionPolicy", fmt.Sprintf("%T", reconnectionPolicy)))
		time.Sleep(reconnectionPolicy.GetInterval(retries))
	}

	if pool.keyspace != "" {
		// set the keyspace
		if err = conn.UseKeyspace(pool.keyspace); err != nil {
			conn.Close()
			return false, err
		}
	}

	return pool.addConn(conn), nil
}

// addConn places conn in the pool and closes the connections that no longer
// fit, which may include conn. It reports whether conn filled a slot.
func (pool *hostConnPool) addConn(conn *Conn) (filled bool) {
	filled, toClose := pool.place(conn)
	closeConns(toClose)
	return filled
}

// place adds a newly established connection to the slot its layout assigns it
// to. It reports whether conn filled a slot, and returns the connections the
// caller must close, which may include conn.
func (pool *hostConnPool) place(conn *Conn) (filled bool, toClose []*Conn) {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	st := pool.state.Load()
	if st.closed {
		return false, []*Conn{conn}
	}

	e := st.edit()
	if e.layout == nil {
		e.reset(pool.newLayout(conn), conn.supported, pool.size)
		pool.logger.Debug("Pool built the host's connection layout.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldInt("slots", len(e.slots)), NewLogFieldInt("conns_per_slot", e.perSlot))
	}

	slot, ok := pool.slotOf(e.layout, len(e.slots), conn)
	if !ok {
		oldSlots := len(e.slots)
		toClose = e.relayout(pool, pool.newLayout(conn), conn.supported)
		pool.logger.Warning("Pool rebuilt the host's connection layout because a new connection did not fit it.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldInt("old_slots", oldSlots), NewLogFieldInt("slots", len(e.slots)),
			NewLogFieldInt("closed_conns", len(toClose)))

		if slot, ok = pool.slotOf(e.layout, len(e.slots), conn); !ok {
			pool.logger.Error("Pool closed a new connection that does not fit the layout built from its own options.",
				NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
				NewLogFieldString("policy", fmt.Sprintf("%T", pool.policy)))
			pool.state.Store(e.state())
			return false, append(toClose, conn)
		}
	}

	if t := conn.target; t != nil && t.Slots == len(e.slots) && t.Slot != slot {
		pool.targetMissed(t.Slot, slot)
	}
	// The host may have changed options that do not change its layout, such
	// as the ports a targeted dialer connects to.
	e.supported = conn.supported

	filled = e.add(slot, conn)
	if !filled && !e.spare(slot, conn) {
		toClose = append(toClose, conn)
	}
	if e.full() {
		toClose = append(toClose, e.takeSpares()...)
	}

	pool.state.Store(e.state())
	return filled, toClose
}

// targetMissed records that a connection targeted at slot want landed in slot
// got, and stops targeting new connections for targetMissCooldown.
func (pool *hostConnPool) targetMissed(want, got int) {
	if !pool.stopTargeting() {
		return
	}
	pool.logger.Warning("Pool stopped targeting connections at slots because a targeted connection landed in another slot. Check for NAT or address translation that changes source ports.",
		NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
		NewLogFieldInt("target_slot", want), NewLogFieldInt("slot", got),
		NewLogFieldString("cooldown", targetMissCooldown.String()))
}

// targetedHandshakeFailed records that a targeted connection failed its
// handshake with err, and stops targeting new connections for
// targetMissCooldown.
func (pool *hostConnPool) targetedHandshakeFailed(err error) {
	if !pool.stopTargeting() {
		return
	}
	pool.logger.Warning("Pool stopped targeting connections at slots because the handshake of a targeted connection failed. Check what the host dialer's targeted connections reach.",
		NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
		NewLogFieldError("err", err), NewLogFieldString("cooldown", targetMissCooldown.String()))
}

// stopTargeting stops targeting new connections at slots for
// targetMissCooldown, and reports whether the pool was targeting until now.
func (pool *hostConnPool) stopTargeting() bool {
	until := time.Now().Add(targetMissCooldown).UnixNano()
	return pool.untargetedUntil.Swap(until) <= time.Now().UnixNano()
}

// newLayout returns the layout of the pool's host given the options of conn.
func (pool *hostConnPool) newLayout(conn *Conn) HostLayout {
	layout := pool.policy.HostLayout(pool.host, conn.supported)
	if layout == nil {
		pool.logger.Error("Connection selection policy returned no host layout, using a single slot.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldString("policy", fmt.Sprintf("%T", pool.policy)))
		return singleSlotLayout{}
	}
	if slots := layout.Slots(); slots < 1 || slots > MaxHostLayoutSlots {
		pool.logger.Error("Connection selection policy returned a host layout with an invalid number of slots, using a single slot.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldString("policy", fmt.Sprintf("%T", pool.policy)), NewLogFieldInt("slots", slots))
		return singleSlotLayout{}
	}
	return layout
}

// slotOf returns the slot of conn in layout, which has slots slots.
func (pool *hostConnPool) slotOf(layout HostLayout, slots int, conn *Conn) (int, bool) {
	slot, ok := layout.SlotOf(conn.supported)
	if ok && (slot < 0 || slot >= slots) {
		pool.logger.Error("Host layout assigned a connection to a slot it does not have.",
			NewLogFieldIP("host_addr", pool.host.ConnectAddress()), NewLogFieldString("host_id", pool.host.HostID()),
			NewLogFieldInt("slot", slot), NewLogFieldInt("slots", slots))
		return 0, false
	}
	return slot, ok
}

// handle any error from a Conn
func (pool *hostConnPool) HandleError(conn *Conn, err error, closed bool) {
	if !closed {
		// still an open connection, so continue using it
		return
	}

	// TODO: track the number of errors per host and detect when a host is dead,
	// then also have something which can detect when a host comes back.
	open, short := pool.removeConn(conn)
	if !open {
		return
	}

	pool.logger.Info("Pool connection error.",
		NewLogFieldString("addr", conn.addr), NewLogFieldError("err", err))

	if short {
		pool.requestFill()
	}
}

// removeConn removes conn from the pool, replacing it with a spare of its slot
// if there is one. open reports whether the pool is open; short reports whether
// the pool now has fewer connections than it wants.
func (pool *hostConnPool) removeConn(conn *Conn) (open, short bool) {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	st := pool.state.Load()
	if st.closed {
		return false, false
	}

	e := st.edit()
	if !e.remove(conn) {
		return true, false
	}
	next := e.state()
	pool.state.Store(next)
	return true, len(next.all) < next.want
}

// hostPoolEdit is a mutable copy of a hostPoolState, used under hostConnPool.mu
// to build the next snapshot.
type hostPoolEdit struct {
	layout    HostLayout
	supported map[string][]string
	perSlot   int
	slots     [][]*Conn
	spares    [][]*Conn
	nSpares   int
}

func (st *hostPoolState) edit() *hostPoolEdit {
	return &hostPoolEdit{
		layout:    st.layout,
		supported: st.supported,
		perSlot:   st.perSlot,
		slots:     copySlots(st.slots),
		spares:    copySlots(st.spares),
		nSpares:   st.nSpares,
	}
}

func copySlots(slots [][]*Conn) [][]*Conn {
	c := make([][]*Conn, len(slots))
	for i, conns := range slots {
		c[i] = append([]*Conn(nil), conns...)
	}
	return c
}

// reset empties e and organizes it by layout, built from supported, for a
// pool of size connections.
func (e *hostPoolEdit) reset(layout HostLayout, supported map[string][]string, size int) {
	slots := layout.Slots()
	e.layout = layout
	e.supported = supported
	e.perSlot = (size + slots - 1) / slots
	e.slots = make([][]*Conn, slots)
	e.spares = make([][]*Conn, slots)
	e.nSpares = 0
}

// relayout moves e's connections into layout. It returns the connections that
// do not fit, which the caller must close.
func (e *hostPoolEdit) relayout(pool *hostConnPool, layout HostLayout, supported map[string][]string) (misfits []*Conn) {
	old := append(e.allConns(), e.allSpares()...)
	e.reset(layout, supported, pool.size)

	for _, conn := range old {
		slot, ok := pool.slotOf(layout, len(e.slots), conn)
		if !ok || (!e.add(slot, conn) && !e.spare(slot, conn)) {
			misfits = append(misfits, conn)
		}
	}
	return misfits
}

// add adds conn to slot if the slot has room.
func (e *hostPoolEdit) add(slot int, conn *Conn) bool {
	if len(e.slots[slot]) >= e.perSlot {
		return false
	}
	e.slots[slot] = append(e.slots[slot], conn)
	return true
}

// spare keeps conn as a spare of slot if the pool may hold another spare.
func (e *hostPoolEdit) spare(slot int, conn *Conn) bool {
	if e.nSpares >= maxSparesPerSlot*len(e.slots) {
		return false
	}
	e.spares[slot] = append(e.spares[slot], conn)
	e.nSpares++
	return true
}

// remove removes conn from e. A connection removed from a slot is replaced by
// a spare of that slot, if any.
func (e *hostPoolEdit) remove(conn *Conn) bool {
	for slot, conns := range e.slots {
		for i, candidate := range conns {
			if candidate != conn {
				continue
			}
			e.slots[slot] = append(conns[:i:i], conns[i+1:]...)
			if spares := e.spares[slot]; len(spares) > 0 {
				e.slots[slot] = append(e.slots[slot], spares[len(spares)-1])
				e.spares[slot] = spares[:len(spares)-1]
				e.nSpares--
			}
			return true
		}
	}
	for slot, spares := range e.spares {
		for i, candidate := range spares {
			if candidate == conn {
				e.spares[slot] = append(spares[:i:i], spares[i+1:]...)
				e.nSpares--
				return true
			}
		}
	}
	return false
}

func (e *hostPoolEdit) full() bool {
	for _, conns := range e.slots {
		if len(conns) < e.perSlot {
			return false
		}
	}
	return true
}

func (e *hostPoolEdit) takeSpares() []*Conn {
	spares := e.allSpares()
	e.spares = make([][]*Conn, len(e.slots))
	e.nSpares = 0
	return spares
}

func (e *hostPoolEdit) allConns() []*Conn {
	var all []*Conn
	for _, conns := range e.slots {
		all = append(all, conns...)
	}
	return all
}

func (e *hostPoolEdit) allSpares() []*Conn {
	var all []*Conn
	for _, conns := range e.spares {
		all = append(all, conns...)
	}
	return all
}

func (e *hostPoolEdit) state() *hostPoolState {
	return &hostPoolState{
		layout:    e.layout,
		supported: e.supported,
		perSlot:   e.perSlot,
		want:      e.perSlot * len(e.slots),
		slots:     e.slots,
		all:       e.allConns(),
		spares:    e.spares,
		nSpares:   e.nSpares,
	}
}
