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

	port     int
	numConns int
	keyspace string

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
type hostConnPool struct {
	session  *Session
	host     *HostInfo
	port     int
	size     int
	keyspace string

	// mu serializes changes to state; readers load state without locking.
	// Connections must not be closed while mu is held: closing a connection can
	// call HandleError, which takes mu.
	mu    sync.Mutex
	state atomic.Pointer[hostPoolState]
	// filling is set by the single goroutine allowed to fill the pool and
	// cleared by fillingStopped.
	filling atomic.Bool

	pos    uint32
	logger StructuredLogger

	// testFillingStoppedHook is called by fillingStopped before it clears
	// filling.
	testFillingStoppedHook func()
}

// hostPoolState is an immutable snapshot of a pool's connections. Every change
// publishes a new snapshot, so picking a connection takes no lock.
type hostPoolState struct {
	conns  []*Conn
	closed bool
}

func (h *hostConnPool) String() string {
	st := h.state.Load()
	return fmt.Sprintf("[filling=%v closed=%v conns=%v size=%v host=%v]",
		h.filling.Load(), st.closed, len(st.conns), h.size, h.host)
}

func newHostConnPool(session *Session, host *HostInfo, port, size int,
	keyspace string) *hostConnPool {

	pool := &hostConnPool{
		session:  session,
		host:     host,
		port:     port,
		size:     size,
		keyspace: keyspace,
		logger:   session.logger,
	}
	pool.state.Store(&hostPoolState{})

	// the pool is not filled or connected
	return pool
}

// Pick a connection from this connection pool for the given query.
func (pool *hostConnPool) Pick() *Conn {
	st := pool.state.Load()
	if st.closed {
		return nil
	}

	size := len(st.conns)
	if size < pool.size {
		pool.requestFill()

		if size == 0 {
			return nil
		}
	}

	// Reduce in uint32: on 32-bit platforms the counter overflows int.
	start := int(atomic.AddUint32(&pool.pos, 1) % uint32(size))

	var (
		leastBusyConn    *Conn
		streamsAvailable int
	)

	// find the conn which has the most available streams, this is racy
	for i := 0; i < size; i++ {
		conn := st.conns[(start+i)%size]
		if streams := conn.AvailableStreams(); streams > streamsAvailable {
			leastBusyConn = conn
			streamsAvailable = streams
		}
	}

	return leastBusyConn
}

// Size returns the number of connections currently active in the pool
func (pool *hostConnPool) Size() int {
	return len(pool.state.Load().conns)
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

	for _, conn := range st.conns {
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
	startCount := len(st.conns)

	fillCount := pool.size - startCount
	if st.closed || fillCount <= 0 {
		pool.filling.Store(false)
		return
	}

	// fill only the first connection synchronously
	if startCount == 0 {
		err := pool.connect()
		pool.logConnectErr(err)

		if err != nil {
			// probably unreachable host
			pool.fillingStopped(err)
			return
		}
		pool.session.handlePoolConnected(pool)

		// filled one
		fillCount--
	}

	// fill the rest of the pool asynchronously
	go func() {
		err := pool.connectMany(fillCount)

		// mark the end of filling
		pool.fillingStopped(err)

		if err == nil && startCount > 0 {
			pool.session.handlePoolConnected(pool)
		}
	}()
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

	if pool.testFillingStoppedHook != nil {
		pool.testFillingStoppedHook()
	}
	// Clear filling before reading the pool: a connection lost earlier, whose
	// refill request this fill absorbed, is then counted below, and one lost
	// later starts a fill of its own.
	pool.filling.Store(false)
	st := pool.state.Load()
	count := len(st.conns)
	closed := st.closed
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
	if err == nil && !closed && count < pool.size {
		pool.requestFill()
	}
}

// connectMany creates new connections concurrent.
func (pool *hostConnPool) connectMany(count int) error {
	if count == 0 {
		return nil
	}
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		connectErr error
	)
	wg.Add(count)
	for i := 0; i < count; i++ {
		go func() {
			defer wg.Done()
			err := pool.connect()
			pool.logConnectErr(err)
			if err != nil {
				mu.Lock()
				connectErr = err
				mu.Unlock()
			}
		}()
	}
	// wait for all connections are done
	wg.Wait()

	return connectErr
}

// create a new connection to the host and add it to the pool
func (pool *hostConnPool) connect() (err error) {
	// TODO: provide a more robust connection retry mechanism, we should also
	// be able to detect hosts that come up by trying to connect to downed ones.
	// try to connect
	var conn *Conn
	reconnectionPolicy := pool.session.cfg.ReconnectionPolicy
	for retries := 0; ; retries++ {
		conn, err = pool.session.connect(pool.session.ctx, pool.host, pool)
		if err == nil {
			break
		}
		if opErr, isOpErr := err.(*net.OpError); isOpErr {
			// if the error is not a temporary error (ex: network unreachable) don't
			//  retry
			if !opErr.Temporary() {
				return err
			}
		}
		if retries >= reconnectionPolicy.GetMaxRetries() {
			return err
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
			return err
		}
	}

	pool.addConn(conn)
	return nil
}

// addConn adds conn to the pool, or closes it if the pool is closed.
func (pool *hostConnPool) addConn(conn *Conn) {
	pool.mu.Lock()
	st := pool.state.Load()
	if st.closed {
		pool.mu.Unlock()
		conn.Close()
		return
	}
	conns := make([]*Conn, len(st.conns), len(st.conns)+1)
	copy(conns, st.conns)
	pool.state.Store(&hostPoolState{conns: append(conns, conn)})
	pool.mu.Unlock()
}

// handle any error from a Conn
func (pool *hostConnPool) HandleError(conn *Conn, err error, closed bool) {
	if !closed {
		// still an open connection, so continue using it
		return
	}

	// TODO: track the number of errors per host and detect when a host is dead,
	// then also have something which can detect when a host comes back.
	open, removed := pool.removeConn(conn)
	if !open {
		return
	}

	pool.logger.Info("Pool connection error.",
		NewLogFieldString("addr", conn.addr), NewLogFieldError("err", err))

	if removed {
		// lost a connection, so fill the pool
		pool.requestFill()
	}
}

// removeConn removes conn from the pool. open reports whether the pool is open;
// removed reports whether conn was part of it.
func (pool *hostConnPool) removeConn(conn *Conn) (open, removed bool) {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	st := pool.state.Load()
	if st.closed {
		return false, false
	}

	for i, candidate := range st.conns {
		if candidate != conn {
			continue
		}
		conns := make([]*Conn, 0, len(st.conns)-1)
		conns = append(conns, st.conns[:i]...)
		conns = append(conns, st.conns[i+1:]...)
		pool.state.Store(&hostPoolState{conns: conns})
		return true, true
	}
	return true, false
}
