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
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
)

const (
	defaultProto = protoVersion4
)

func TestApprove(t *testing.T) {
	tests := map[bool]bool{
		approve("org.apache.cassandra.auth.PasswordAuthenticator", []string{}):                                             true,
		approve("org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator", []string{}):                        true,
		approve("org.apache.cassandra.auth.MutualTlsAuthenticator", []string{}):                                            true,
		approve("com.instaclustr.cassandra.auth.SharedSecretAuthenticator", []string{}):                                    true,
		approve("com.datastax.bdp.cassandra.auth.DseAuthenticator", []string{}):                                            true,
		approve("io.aiven.cassandra.auth.AivenAuthenticator", []string{}):                                                  true,
		approve("com.amazon.helenus.auth.HelenusAuthenticator", []string{}):                                                true,
		approve("com.ericsson.bss.cassandra.ecaudit.auth.AuditAuthenticator", []string{}):                                  true,
		approve("com.scylladb.auth.SaslauthdAuthenticator", []string{}):                                                    true,
		approve("com.scylladb.auth.TransitionalAuthenticator", []string{}):                                                 true,
		approve("com.instaclustr.cassandra.auth.InstaclustrPasswordAuthenticator", []string{}):                             true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{}):                                                 true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", nil):                                                        true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{"com.apache.cassandra.auth.FakeAuthenticator"}):    true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{"com.apache.cassandra.auth.NotFakeAuthenticator"}): false,
	}
	for k, v := range tests {
		if k != v {
			t.Fatalf("expected '%v', got '%v'", k, v)
		}
	}
}

func TestJoinHostPort(t *testing.T) {
	tests := map[string]string{
		"127.0.0.1:0": JoinHostPort("127.0.0.1", 0),
		"127.0.0.1:1": JoinHostPort("127.0.0.1:1", 9142),
		"[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:0": JoinHostPort("2001:0db8:85a3:0000:0000:8a2e:0370:7334", 0),
		"[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:1": JoinHostPort("[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:1", 9142),
	}
	for k, v := range tests {
		if k != v {
			t.Fatalf("expected '%v', got '%v'", k, v)
		}
	}
}

func testCluster(proto protoVersion, addresses ...string) *ClusterConfig {
	cluster := NewCluster(addresses...)
	cluster.ProtoVersion = int(proto)
	cluster.disableControlConn = true
	return cluster
}

func TestSimple(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func TestSSLSimple(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	db, err := createTestSslCluster(srv.Address, defaultProto, true).CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func TestSSLSimpleNoClientCert(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	db, err := createTestSslCluster(srv.Address, defaultProto, false).CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func createTestSslCluster(addr string, proto protoVersion, useClientCert bool) *ClusterConfig {
	cluster := testCluster(proto, addr)
	sslOpts := &SslOptions{
		CaPath:                 "testdata/pki/ca.crt",
		EnableHostVerification: false,
	}

	if useClientCert {
		sslOpts.CertPath = "testdata/pki/gocql.crt"
		sslOpts.KeyPath = "testdata/pki/gocql.key"
	}

	cluster.SslOpts = sslOpts
	return cluster
}

func TestClosed(t *testing.T) {
	t.Skip("Skipping the execution of TestClosed for now to try to concentrate on more important test failures on Travis")

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	session, err := newTestSession(defaultProto, srv.Address)
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	session.Close()

	if err := session.Query("void").Exec(); err != ErrSessionClosed {
		t.Fatalf("0x%x: expected %#v, got %#v", defaultProto, ErrSessionClosed, err)
	}
}

func newTestSession(proto protoVersion, addresses ...string) (*Session, error) {
	return testCluster(proto, addresses...).CreateSession()
}

func TestDNSLookupConnected(t *testing.T) {
	log := newTestLogger(LogLevelDebug)

	// Override the defaul DNS resolver and restore at the end
	failDNS = true
	defer func() { failDNS = false }()

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := NewCluster("cassandra1.invalid", srv.Address, "cassandra2.invalid")
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true

	// CreateSession() should attempt to resolve the DNS name "cassandraX.invalid"
	// and fail, but continue to connect via srv.Address
	_, err := cluster.CreateSession()
	if err != nil {
		t.Fatal("CreateSession() should have connected")
	}

	if !strings.Contains(log.String(), "gocql: DNS error") {
		t.Fatalf("Expected to receive dns error log message  - got '%s' instead", log.String())
	}
}

func TestDNSLookupError(t *testing.T) {
	log := newTestLogger(LogLevelDebug)

	// Override the defaul DNS resolver and restore at the end
	failDNS = true
	defer func() { failDNS = false }()

	cluster := NewCluster("cassandra1.invalid", "cassandra2.invalid")
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true

	// CreateSession() should attempt to resolve each DNS name "cassandraX.invalid"
	// and fail since it could not resolve any dns entries
	_, err := cluster.CreateSession()
	if err == nil {
		t.Fatal("CreateSession() should have returned an error")
	}

	if !strings.Contains(log.String(), "gocql: DNS error") {
		t.Fatalf("Expected to receive dns error log message  - got '%s' instead", log.String())
	}

	if err.Error() != "gocql: unable to create session: failed to resolve any of the provided hostnames" {
		t.Fatalf("Expected CreateSession() to fail with message  - got '%s' instead", err.Error())
	}
}

func TestStartupTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := newTestLogger(LogLevelDebug)

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	// Tell the server to never respond to Startup frame
	atomic.StoreInt32(&srv.TimeoutOnStartup, 1)

	startTime := time.Now()
	cluster := NewCluster(srv.Address)
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true
	// Set very long query connection timeout
	// so we know CreateSession() is using the ConnectTimeout
	cluster.Timeout = time.Second * 5
	cluster.ConnectTimeout = 600 * time.Millisecond

	// Create session should timeout during connect attempt
	_, err := cluster.CreateSession()
	if err == nil {
		t.Fatal("CreateSession() should have returned a timeout error")
	}

	elapsed := time.Since(startTime)
	if elapsed > time.Second*5 {
		t.Fatal("ConnectTimeout is not respected")
	}

	if !errors.Is(err, ErrNoConnectionsStarted) {
		t.Fatalf("Expected to receive no connections error - got '%s'", err)
	}

	if !strings.Contains(log.String(), "no response to connection startup within timeout") && !strings.Contains(log.String(), "no response received from cassandra within timeout period") {
		t.Fatalf("Expected to receive timeout log message  - got '%s'", log.String())
	}

	cancel()
}

func TestTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 2 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		select {
		case <-time.After(5 * time.Second):
			t.Errorf("no timeout")
		case <-ctx.Done():
		}
	}()

	now := time.Now()
	err = db.Query("timeout").ExecContext(ctx)
	if err == nil {
		t.Fatal("expected error got nil")
	}
	cancel()
	wg.Wait()

	elapsed := time.Since(now)
	if elapsed < 1*time.Second || elapsed > 4*time.Second {
		t.Fatalf("timeout is not respected (took %v)", elapsed.String())
	}
}

func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 1 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// Make sure we finish the query without leftovers
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		err = db.Query("timeout").ExecContext(ctx)
		wg.Done()
	}()

	// The query will timeout after about 1 seconds, so cancel it after a short pause
	time.AfterFunc(20*time.Millisecond, cancel)
	wg.Wait()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected to get context cancel error: '%v', got '%v'", context.Canceled, err)
	}
}

type testQueryObserver struct {
	metrics map[string]*hostMetrics
	logger  StructuredLogger
}

func (o *testQueryObserver) ObserveQuery(ctx context.Context, q ObservedQuery) {
	host := q.Host.ConnectAddress().String()
	o.metrics[host] = q.Metrics
	o.logger.Debug("Observed query.",
		NewLogFieldString("stmt", q.Statement),
		NewLogFieldInt("rows", q.Rows),
		NewLogFieldString("duration", q.End.Sub(q.Start).String()),
		NewLogFieldString("host", host),
		NewLogFieldInt("attempts", q.Metrics.Attempts),
		NewLogFieldString("latency", strconv.FormatInt(q.Metrics.TotalLatency, 10)),
		NewLogFieldError("err", q.Err))
}

func (o *testQueryObserver) GetMetrics(host *HostInfo) *hostMetrics {
	return o.metrics[host.ConnectAddress().String()]
}

// TestQueryRetry will test to make sure that gocql will execute
// the exact amount of retry queries designated by the user.
func TestQueryRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	db, err := newTestSession(defaultProto, srv.Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
			t.Errorf("no timeout")
		}
	}()

	rt := &SimpleRetryPolicy{NumRetries: 1}

	qry := db.Query("kill").RetryPolicy(rt)
	iter := qry.Iter()
	err = iter.Close()
	if err == nil {
		t.Fatalf("expected error")
	}

	requests := atomic.LoadInt64(&srv.nKillReq)
	attempts := iter.Attempts()
	if requests != int64(attempts) {
		t.Fatalf("expected requests %v to match query attempts %v", requests, attempts)
	}

	// the query will only be attempted once, but is being retried
	if requests != int64(rt.NumRetries) {
		t.Fatalf("failed to retry the query %v time(s). Query executed %v times", rt.NumRetries, requests-1)
	}
}

func TestQueryMultinodeWithMetrics(t *testing.T) {
	log := newTestLogger(LogLevelNone)
	defer func() {
		os.Stdout.WriteString(log.String())
	}()

	// Build a 3 node cluster to test host metric mapping
	var nodes []*TestServer
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	// Can do with 1 context for all servers
	ctx := context.Background()
	for _, ip := range addresses {
		srv := NewTestServerWithAddress(ip+":0", t, defaultProto, ctx)
		defer srv.Stop()
		nodes = append(nodes, srv)
	}

	db, err := newTestSession(defaultProto, nodes[0].Address, nodes[1].Address, nodes[2].Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// 1 retry per host
	rt := &SimpleRetryPolicy{NumRetries: 3}
	observer := &testQueryObserver{metrics: make(map[string]*hostMetrics), logger: log}
	qry := db.Query("kill").RetryPolicy(rt).Observer(observer).Idempotent(true)
	iter := qry.Iter()
	err = iter.Close()
	if err == nil {
		t.Fatalf("expected error")
	}
	totalLatency := int64(0)
	totalAttempts := int64(0)

	for i, ip := range addresses {
		host := &HostInfo{connectAddress: net.ParseIP(ip)}
		observedMetrics := observer.GetMetrics(host)
		requests := int(atomic.LoadInt64(&nodes[i].nKillReq))

		if requests != observedMetrics.Attempts {
			t.Fatalf("expected observed attempts %v to match server requests %v on host %v", observedMetrics.Attempts, requests, ip)
		}

		observedLatency := observedMetrics.TotalLatency
		totalLatency += observedLatency
		totalAttempts += int64(observedMetrics.Attempts)
	}

	observedLatency := totalLatency / totalAttempts
	if observedLatency != iter.Latency() {
		t.Fatalf("expected observed latency %v (%v/%v) to match query latency %v", observedLatency, totalLatency, totalAttempts, iter.Latency())
	}

	// the query will only be attempted once, but is being retried
	attempts := iter.Attempts()
	if attempts != rt.NumRetries {
		t.Fatalf("failed to retry the query %v time(s). Query executed %v times", rt.NumRetries, attempts)
	}

}

type testRetryPolicy struct {
	NumRetries int
}

func (t *testRetryPolicy) Attempt(qry RetryableQuery) bool {
	return qry.Attempts() <= t.NumRetries
}
func (t *testRetryPolicy) GetRetryType(err error) RetryType {
	return Retry
}

func TestSpeculativeExecution(t *testing.T) {
	log := newTestLogger(LogLevelDebug)
	defer func() {
		os.Stdout.WriteString(log.String())
	}()

	// Build a 3 node cluster
	var nodes []*TestServer
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	// Can do with 1 context for all servers
	ctx := context.Background()
	for _, ip := range addresses {
		srv := NewTestServerWithAddress(ip+":0", t, defaultProto, ctx)
		defer srv.Stop()
		nodes = append(nodes, srv)
	}

	db, err := newTestSession(defaultProto, nodes[0].Address, nodes[1].Address, nodes[2].Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// Create a test retry policy, 6 retries will cover 2 executions
	rt := &testRetryPolicy{NumRetries: 8}
	// test Speculative policy with 1 additional execution
	sp := &SimpleSpeculativeExecution{NumAttempts: 1, TimeoutDelay: 200 * time.Millisecond}

	// Build the query
	qry := db.Query("speculative").RetryPolicy(rt).SetSpeculativeExecutionPolicy(sp).Idempotent(true)

	// Execute the query and close, check that it doesn't error out
	if err := qry.Exec(); err != nil {
		t.Errorf("The query failed with '%v'!\n", err)
	}
	requests1 := atomic.LoadInt64(&nodes[0].nKillReq)
	requests2 := atomic.LoadInt64(&nodes[1].nKillReq)
	requests3 := atomic.LoadInt64(&nodes[2].nKillReq)

	// Spec Attempts == 1, so expecting to see only 1 regular + 1 speculative = 2 nodes attempted
	if requests1 != 0 && requests2 != 0 && requests3 != 0 {
		t.Error("error: all 3 nodes were attempted, should have been only 2")
	}

	// Only the 4th request will generate results, so
	if requests1 != 4 && requests2 != 4 && requests3 != 4 {
		t.Error("error: none of 3 nodes was attempted 4 times!")
	}

	// "speculative" query will succeed on one arbitrary node after 4 attempts, so
	// expecting to see 4 (on successful node) + not more than 2 (as cancelled on another node) == 6
	if requests1+requests2+requests3 > 6 {
		t.Errorf("error: expected to see 6 attempts, got %v\n", requests1+requests2+requests3)
	}
}

// This tests that the policy connection pool handles SSL correctly
func TestPolicyConnPoolSSL(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := createTestSslCluster(srv.Address, defaultProto, true)
	cluster.PoolConfig.HostSelectionPolicy = RoundRobinHostPolicy()

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("failed to create new session: %v", err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("query failed due to error: %v", err)
	}
	db.Close()

	// wait for the pool to drain
	time.Sleep(100 * time.Millisecond)
	size := db.pool.Size()
	if size != 0 {
		t.Fatalf("connection pool did not drain, still contains %d connections", size)
	}
}

func TestQueryTimeout(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1 * time.Millisecond

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	ch := make(chan error, 1)

	go func() {
		err := db.Query("timeout").Exec()
		if err != nil {
			ch <- err
			return
		}
		t.Errorf("err was nil, expected to get a timeout after %v", db.cfg.Timeout)
	}()

	select {
	case err := <-ch:
		if err != ErrTimeoutNoResponse {
			t.Fatalf("expected to get %v for timeout got %v", ErrTimeoutNoResponse, err)
		}
	case <-time.After(40*time.Millisecond + db.cfg.Timeout):
		// ensure that the query goroutines have been scheduled
		t.Fatalf("query did not timeout after %v", db.cfg.Timeout)
	}
}

func BenchmarkSingleConn(b *testing.B) {
	srv := NewTestServer(b, 3, context.Background())
	defer srv.Stop()

	cluster := testCluster(3, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 500 * time.Millisecond
	cluster.NumConns = 1
	db, err := cluster.CreateSession()
	if err != nil {
		b.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := db.Query("void").Exec()
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestQueryTimeoutReuseStream(t *testing.T) {
	t.Skip("no longer tests anything")
	// TODO(zariel): move this to conn test, we really just want to check what
	// happens when a conn is

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1 * time.Millisecond
	cluster.NumConns = 1

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	db.Query("slow").Exec()

	err = db.Query("void").Exec()
	if err != nil {
		t.Fatal(err)
	}
}

func TestQueryTimeoutClose(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1000 * time.Millisecond
	cluster.NumConns = 1

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}

	ch := make(chan error)
	go func() {
		err := db.Query("timeout").Exec()
		ch <- err
	}()
	// ensure that the above goroutine gets sheduled
	time.Sleep(50 * time.Millisecond)

	db.Close()
	select {
	case err = <-ch:
	case <-time.After(1 * time.Second):
		t.Fatal("timedout waiting to get a response once cluster is closed")
	}

	if err != ErrConnectionClosed {
		t.Fatalf("expected to get %v got %v", ErrConnectionClosed, err)
	}
}

func TestStream0(t *testing.T) {
	// TODO: replace this with type check
	const expErr = "gocql: received unexpected frame on stream 0"

	var buf bytes.Buffer
	f := newFramer(nil, protoVersion4, GlobalTypes)
	f.writeHeader(0, opResult, 0)
	f.writeInt(resultKindVoid)
	f.buf[0] |= 0x80
	if err := f.finish(); err != nil {
		t.Fatal(err)
	}
	if err := f.writeTo(&buf); err != nil {
		t.Fatal(err)
	}

	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	conn := &Conn{
		r: &connReader{
			r:    bufio.NewReader(&buf),
			conn: clientConn,
		},
		streams: streams.New(protoVersion4),
		session: &Session{
			types: GlobalTypes,
		},
		logger: NewLogger(LogLevelNone),
	}

	err := conn.recv(context.Background())
	if err == nil {
		t.Fatal("expected to get an error on stream 0")
	} else if !strings.HasPrefix(err.Error(), expErr) {
		t.Fatalf("expected to get error prefix %q got %q", expErr, err.Error())
	}
}

func TestContext_Timeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 5 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel = context.WithCancel(ctx)
	cancel()

	err = db.Query("timeout").WithContext(ctx).Exec()
	if err != context.Canceled {
		t.Fatalf("expected to get context cancel error: %v got %v", context.Canceled, err)
	}
}

func TestContext_CanceledBeforeExec(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var reqCount uint64

	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		recvHook: func(f *framer) {
			if f.header.op == opStartup || f.header.op == opOptions {
				// ignore statup and heartbeat messages
				return
			}
			atomic.AddUint64(&reqCount, 1)
		},
	}.newServer(t, ctx)

	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 5 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	startupRequestCount := atomic.LoadUint64(&reqCount)

	ctx, cancel = context.WithCancel(ctx)
	cancel()

	err = db.Query("timeout").WithContext(ctx).Exec()
	if err != context.Canceled {
		t.Fatalf("expected to get context cancel error: %v got %v", context.Canceled, err)
	}

	// Queries are executed by separate goroutine and we don't have a synchronization point that would allow us to
	// check if a request was sent or not.
	// Fall back to waiting a little bit.
	time.Sleep(100 * time.Millisecond)

	queryRequestCount := atomic.LoadUint64(&reqCount) - startupRequestCount
	if queryRequestCount != 0 {
		t.Fatalf("expected that no request is sent to server, sent %d requests", queryRequestCount)
	}
}

// tcpConnPair returns a matching set of a TCP client side and server side connection.
func tcpConnPair() (s, c net.Conn, err error) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		// maybe ipv6 works, if ipv4 fails?
		l, err = net.Listen("tcp6", "[::1]:0")
		if err != nil {
			return nil, nil, err
		}
	}
	defer l.Close() // we only try to accept one connection, so will stop listening.

	addr := l.Addr()
	done := make(chan struct{})
	var errDial error
	go func(done chan<- struct{}) {
		c, errDial = net.Dial(addr.Network(), addr.String())
		close(done)
	}(done)

	s, err = l.Accept()
	<-done

	if err == nil {
		err = errDial
	}

	if err != nil {
		if s != nil {
			s.Close()
		}
		if c != nil {
			c.Close()
		}
	}

	return s, c, err
}

func TestWriteCoalescing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client, err := tcpConnPair()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{}, 1)
	var (
		buf      bytes.Buffer
		bufMutex sync.Mutex
	)
	go func() {
		defer close(done)
		defer server.Close()
		var err error
		b := make([]byte, 256)
		var n int
		for {
			if n, err = server.Read(b); err != nil {
				break
			}
			bufMutex.Lock()
			buf.Write(b[:n])
			bufMutex.Unlock()
		}
		if err != io.EOF {
			t.Errorf("unexpected read error: %v", err)
		}
	}()
	enqueued := make(chan struct{})
	resetTimer := make(chan struct{})
	w := &writeCoalescer{
		writeCh: make(chan writeRequest),
		c:       client,
		quit:    ctx.Done(),
		timeout: 500 * time.Millisecond,
		testEnqueuedHook: func() {
			enqueued <- struct{}{}
		},
		testFlushedHook: func() {
			client.Close()
		},
	}
	timerC := make(chan time.Time, 1)
	go func() {
		w.writeFlusherImpl(timerC, func() { resetTimer <- struct{}{} })
	}()

	go func() {
		if _, err := w.writeContext(context.Background(), []byte("one")); err != nil {
			t.Error(err)
		}
	}()

	go func() {
		if _, err := w.writeContext(context.Background(), []byte("two")); err != nil {
			t.Error(err)
		}
	}()

	<-enqueued
	<-resetTimer
	<-enqueued

	// flush
	timerC <- time.Now()

	<-done

	if got := buf.String(); got != "onetwo" && got != "twoone" {
		t.Fatalf("expected to get %q got %q", "onetwo or twoone", got)
	}
}

func TestWriteCoalescing_WriteAfterClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var buf bytes.Buffer
	defer cancel()
	server, client, err := tcpConnPair()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{}, 1)
	go func() {
		io.Copy(&buf, server)
		server.Close()
		close(done)
	}()
	w := newWriteCoalescer(client, 0, 5*time.Millisecond, ctx.Done())

	// ensure 1 write works
	if _, err := w.writeContext(context.Background(), []byte("one")); err != nil {
		t.Fatal(err)
	}

	client.Close()
	<-done
	if v := buf.String(); v != "one" {
		t.Fatalf("expected buffer to be %q got %q", "one", v)
	}

	// now close and do a write, we should error
	cancel()
	client.Close() // close client conn too, since server won't see the answer anyway.

	if _, err := w.writeContext(context.Background(), []byte("two")); err == nil {
		t.Fatal("expected to get error for write after closing")
	} else if err != io.EOF {
		t.Fatalf("expected to get EOF got %v", err)
	}
}

func TestSkipMetadata(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, protoVersion4, ctx)
	defer srv.Stop()

	db, err := newTestSession(protoVersion4, srv.Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	if err := db.Query("select nometadata").Exec(); err != nil {
		t.Fatalf("expected no error got: %v", err)
	}

	if err := db.Query("select metadata").Exec(); err != nil {
		t.Fatalf("expected no error got: %v", err)
	}
}

type recordingFrameHeaderObserver struct {
	t      *testing.T
	mu     sync.Mutex
	frames []ObservedFrameHeader
}

func (r *recordingFrameHeaderObserver) ObserveFrameHeader(ctx context.Context, frm ObservedFrameHeader) {
	r.mu.Lock()
	r.frames = append(r.frames, frm)
	r.mu.Unlock()
}

func (r *recordingFrameHeaderObserver) getFrames() []ObservedFrameHeader {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.frames
}

func TestFrameHeaderObserver(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	observer := &recordingFrameHeaderObserver{t: t}
	cluster.FrameHeaderObserver = observer

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatal(err)
	}

	frames := observer.getFrames()
	expFrames := []frameOp{opSupported, opReady, opResult}
	if len(frames) != len(expFrames) {
		t.Fatalf("Expected to receive %d frames, instead received %d", len(expFrames), len(frames))
	}

	for i, op := range expFrames {
		if op != frames[i].Opcode {
			t.Fatalf("expected frame %d to be %v got %v", i, op, frames[i])
		}
	}
	voidResultFrame := frames[2]
	if voidResultFrame.Length != int32(4) {
		t.Fatalf("Expected to receive frame with body length 4, instead received body length %d", voidResultFrame.Length)
	}
}

func NewTestServerWithAddress(addr string, t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	return newTestServerOpts{
		addr:     addr,
		protocol: protocol,
	}.newServer(t, ctx)
}

type newTestServerOpts struct {
	addr     string
	protocol uint8
	recvHook func(*framer)

	customRequestHandler       func(srv *TestServer, reqFrame, respFrame *framer) error
	dontFailOnProtocolMismatch bool
}

func (nts newTestServerOpts) newServer(t testing.TB, ctx context.Context) *TestServer {
	laddr, err := net.ResolveTCPAddr("tcp", nts.addr)
	if err != nil {
		t.Fatal(err)
	}

	listen, err := net.ListenTCP("tcp", laddr)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	srv := &TestServer{
		Address:    listen.Addr().String(),
		listen:     listen,
		t:          t,
		protocol:   nts.protocol,
		headerSize: 9,
		ctx:        ctx,
		cancel:     cancel,

		onRecv: nts.recvHook,

		customRequestHandler:       nts.customRequestHandler,
		dontFailOnProtocolMismatch: nts.dontFailOnProtocolMismatch,
	}

	go srv.closeWatch()
	go srv.serve()

	return srv
}

func NewTestServer(t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	return NewTestServerWithAddress("127.0.0.1:0", t, protocol, ctx)
}

func NewSSLTestServer(t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	pem, err := ioutil.ReadFile("testdata/pki/ca.crt")
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(pem) {
		t.Fatalf("Failed parsing or appending certs")
	}
	mycert, err := tls.LoadX509KeyPair("testdata/pki/cassandra.crt", "testdata/pki/cassandra.key")
	if err != nil {
		t.Fatalf("could not load cert")
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{mycert},
		RootCAs:      certPool,
	}
	listen, err := tls.Listen("tcp", "127.0.0.1:0", config)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	srv := &TestServer{
		Address:    listen.Addr().String(),
		listen:     listen,
		t:          t,
		protocol:   protocol,
		headerSize: 9,
		ctx:        ctx,
		cancel:     cancel,
	}

	go srv.closeWatch()
	go srv.serve()
	return srv
}

type TestServer struct {
	Address          string
	TimeoutOnStartup int32
	t                testing.TB
	listen           net.Listener
	nKillReq         int64

	protocol   byte
	headerSize int
	ctx        context.Context
	cancel     context.CancelFunc

	mu     sync.Mutex
	closed bool

	// onRecv is a hook point for tests, called in receive loop.
	onRecv func(*framer)

	// customRequestHandler allows overriding the default request handling for testing purposes.
	customRequestHandler       func(srv *TestServer, reqFrame, respFrame *framer) error
	dontFailOnProtocolMismatch bool
}

func (srv *TestServer) closeWatch() {
	<-srv.ctx.Done()

	srv.mu.Lock()
	defer srv.mu.Unlock()

	srv.closeLocked()
}

func (srv *TestServer) serve() {
	defer srv.listen.Close()
	for !srv.isClosed() {
		conn, err := srv.listen.Accept()
		if err != nil {
			break
		}

		segmentCodec := newSegmentCodec(nil)

		go func(conn net.Conn) {
			var startupCompleted bool
			var useProtoV5 bool

			defer conn.Close()
			for !srv.isClosed() {
				var reader io.Reader = conn

				if useProtoV5 && startupCompleted {
					frame, _, err := decodeSegment(&segmentCodec, conn)
					if err != nil {
						if errors.Is(err, io.EOF) {
							return
						}
						srv.errorLocked(err)
						return
					}
					reader = bytes.NewReader(frame)
				}

				framer, err := srv.readFrame(reader)
				if err != nil {
					if err == io.EOF {
						return
					}
					srv.errorLocked(err)
					return
				}

				if srv.onRecv != nil {
					srv.onRecv(framer)
				}

				srv.process(conn, framer, &useProtoV5, &startupCompleted)
			}
		}(conn)
	}
}

func (srv *TestServer) isClosed() bool {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.closed
}

func (srv *TestServer) closeLocked() {
	if srv.closed {
		return
	}

	srv.closed = true

	srv.listen.Close()
	srv.cancel()
}

func (srv *TestServer) Stop() {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	srv.closeLocked()
}

func (srv *TestServer) errorLocked(err interface{}) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.closed {
		return
	}
	srv.t.Error(err)
}

func (srv *TestServer) process(conn net.Conn, reqFrame *framer, useProtoV5, startupCompleted *bool) {
	head := reqFrame.header
	if head == nil {
		srv.errorLocked("process frame with a nil header")
		return
	}
	// use the configured version unless it wasn't specified
	version := srv.protocol
	if version == 0 {
		version = byte(head.version)
	}
	respFrame := newFramer(nil, version, GlobalTypes)

	if srv.customRequestHandler != nil {
		if err := srv.customRequestHandler(srv, reqFrame, respFrame); err != nil {
			srv.errorLocked(err)
			return
		}
		// Dont like this but...
		goto finish
	}

	switch head.op {
	case opStartup:
		if atomic.LoadInt32(&srv.TimeoutOnStartup) > 0 {
			// Do not respond to startup command
			// wait until we get a cancel signal
			select {
			case <-srv.ctx.Done():
				return
			}
		}
		respFrame.writeHeader(0, opReady, head.stream)
	case opOptions:
		respFrame.writeHeader(0, opSupported, head.stream)
		respFrame.writeShort(0)
	case opQuery:
		query, err := reqFrame.readLongString()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		first := query
		if n := strings.Index(query, " "); n > 0 {
			first = first[:n]
		}
		switch strings.ToLower(first) {
		case "kill":
			atomic.AddInt64(&srv.nKillReq, 1)
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(0x1001)
			respFrame.writeString("query killed")
		case "use":
			respFrame.writeInt(resultKindKeyspace)
			respFrame.writeString(strings.TrimSpace(query[3:]))
		case "void":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindVoid)
		case "timeout":
			<-srv.ctx.Done()
			return
		case "slow":
			go func() {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindVoid)
				respFrame.buf[0] = srv.protocol | 0x80
				select {
				case <-srv.ctx.Done():
					return
				case <-time.After(50 * time.Millisecond):
					respFrame.finish()
					respFrame.writeTo(conn)
				}
			}()
			return
		case "speculative":
			atomic.AddInt64(&srv.nKillReq, 1)
			if atomic.LoadInt64(&srv.nKillReq) > 3 {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindVoid)
				respFrame.writeString("speculative query success on the node " + srv.Address)
			} else {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0x1001)
				respFrame.writeString("speculative error")
				rand.Seed(time.Now().UnixNano())
				<-time.After(time.Millisecond * 120)
			}
		default:
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindVoid)
		}
	case opError:
		respFrame.writeHeader(0, opError, head.stream)
		respFrame.buf = append(respFrame.buf, reqFrame.buf...)
	case opPrepare:
		query, err := reqFrame.readLongString()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		name := strings.TrimPrefix(query, "select ")
		if n := strings.Index(name, " "); n > 0 {
			name = name[:n]
		}
		switch strings.ToLower(name) {
		case "nometadata":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindPrepared)
			// <id>
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, 1))
			// <metadata>
			respFrame.writeInt(0) // <flags>
			respFrame.writeInt(0) // <columns_count>
			if srv.protocol >= protoVersion4 {
				respFrame.writeInt(0) // <pk_count>
			}
			// <result_metadata>
			respFrame.writeInt(int32(flagNoMetaData)) // <flags>
			respFrame.writeInt(0)
		case "metadata":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindPrepared)
			// <id>
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, 2))
			// <metadata>
			respFrame.writeInt(0) // <flags>
			respFrame.writeInt(0) // <columns_count>
			if srv.protocol >= protoVersion4 {
				respFrame.writeInt(0) // <pk_count>
			}
			// <result_metadata>
			respFrame.writeInt(int32(flagGlobalTableSpec)) // <flags>
			respFrame.writeInt(1)                          // <columns_count>
			// <global_table_spec>
			respFrame.writeString("keyspace")
			respFrame.writeString("table")
			// <col_spec_0>
			respFrame.writeString("col0")             // <name>
			respFrame.writeShort(uint16(TypeBoolean)) // <type>
		default:
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(0)
			respFrame.writeString("unsupported query: " + name)
		}
	case opExecute:
		b, err := reqFrame.readShortBytes()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		id := binary.BigEndian.Uint64(b)
		// <query_parameters>
		reqFrame.readConsistency() // <consistency>
		var flags uint32
		if srv.protocol > protoVersion4 {
			ui, err := reqFrame.readInt()
			if err != nil {
				srv.errorLocked(err)
				return
			}
			flags = uint32(ui)
		} else {
			b, err := reqFrame.readByte()
			if err != nil {
				srv.errorLocked(err)
				return
			}
			flags = uint32(b)
		}
		switch id {
		case 1:
			if flags&flagSkipMetaData != 0 {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0)
				respFrame.writeString("skip metadata unexpected")
			} else {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindRows)
				// <metadata>
				respFrame.writeInt(0) // <flags>
				respFrame.writeInt(0) // <columns_count>
				// <rows_count>
				respFrame.writeInt(0)
			}
		case 2:
			if flags&flagSkipMetaData != 0 {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindRows)
				// <metadata>
				respFrame.writeInt(0) // <flags>
				respFrame.writeInt(0) // <columns_count>
				// <rows_count>
				respFrame.writeInt(0)
			} else {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0)
				respFrame.writeString("skip metadata expected")
			}
		default:
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(ErrCodeUnprepared)
			respFrame.writeString("unprepared")
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, id))
		}
	default:
		respFrame.writeHeader(0, opError, head.stream)
		respFrame.writeInt(0)
		respFrame.writeString("not supported")
	}

finish:

	respFrame.buf[0] |= 0x80

	if err := respFrame.finish(); err != nil {
		srv.errorLocked(err)
	}

	if *useProtoV5 && *startupCompleted {
		segmentCodec := newSegmentCodec(nil)
		segment, err := segmentCodec.encode([][]byte{respFrame.buf}, true)
		if err == nil {
			_, err = conn.Write(segment)
		}
		if err != nil {
			srv.errorLocked(err)
			return
		}
	} else {
		if err := respFrame.writeTo(conn); err != nil {
			srv.errorLocked(err)
		}

		if reqFrame.header.op == opStartup {
			*startupCompleted = true
			if head.version == protoVersion5 {
				*useProtoV5 = true
			}
		}
	}
}

func (srv *TestServer) readFrame(reader io.Reader) (*framer, error) {
	buf := make([]byte, srv.headerSize)
	head, err := readHeader(reader, buf)
	if err != nil {
		return nil, err
	}
	framer := newFramer(nil, srv.protocol, GlobalTypes)

	err = framer.readFrame(reader, &head)
	if err != nil {
		return nil, err
	}

	// should be a request frame
	if head.version.response() {
		return nil, fmt.Errorf("expected to read a request frame got version: %v", head.version)
	} else if !srv.dontFailOnProtocolMismatch && head.version.version() != srv.protocol {
		return nil, fmt.Errorf("expected to read protocol version 0x%x got 0x%x", srv.protocol, head.version.version())
	}

	return framer, nil
}

func TestConnProcessAllFramesInSingleSegment(t *testing.T) {
	server, client, err := tcpConnPair()
	require.NoError(t, err)

	c := &Conn{
		r: &connReader{
			conn: server,
			r:    bufio.NewReader(server),
		},
		calls:      make(map[int]*callReq),
		version:    protoVersion5,
		addr:       server.RemoteAddr().String(),
		streams:    streams.New(protoVersion5),
		isSchemaV2: true,
		w: &deadlineContextWriter{
			w:         server,
			timeout:   time.Second * 10,
			semaphore: make(chan struct{}, 1),
			quit:      make(chan struct{}),
		},
		writeTimeout: time.Second * 10,
		session: &Session{
			types: GlobalTypes,
		},
		logger: &defaultLogger{},
	}

	call1 := &callReq{
		timeout:  make(chan struct{}),
		streamID: 1,
		resp:     make(chan callResp),
	}

	call2 := &callReq{
		timeout:  make(chan struct{}),
		streamID: 2,
		resp:     make(chan callResp),
	}

	c.calls[1] = call1
	c.calls[2] = call2

	req := writeQueryFrame{
		statement: "SELECT * FROM system.local",
		params: queryParams{
			consistency: Quorum,
			keyspace:    "gocql_test",
		},
	}

	c.r = newSegmentReader(c.r, newSegmentCodec(nil))

	framer1 := newFramer(nil, protoVersion5, GlobalTypes)
	err = req.buildFrame(framer1, 1)
	require.NoError(t, err)

	framer2 := newFramer(nil, protoVersion5, GlobalTypes)
	err = req.buildFrame(framer2, 2)
	require.NoError(t, err)

	go func() {
		var buf []byte
		buf = append(buf, framer1.buf...)
		buf = append(buf, framer2.buf...)

		segmentCodec := newSegmentCodec(nil)
		segment, err := segmentCodec.encode([][]byte{buf}, true)
		require.NoError(t, err)

		_, err = client.Write(segment)
		require.NoError(t, err)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.recv(ctx)
	}()

	go func() {
		resp1 := <-call1.resp
		close(call1.timeout)
		// Skipping here the header of the frame because resp.framer contains already parsed header
		// and resp.framer.buf contains frame body
		require.Equal(t, framer1.buf[9:], resp1.framer.buf)

		resp2 := <-call2.resp
		close(call2.timeout)
		require.Equal(t, framer2.buf[9:], resp2.framer.buf)
	}()

	select {
	case <-ctx.Done():
		t.Fatal("Timed out waiting for frames")
	case err := <-errCh:
		require.NoError(t, err)
	}
}

type unitFuncQueryObserver func(context.Context, ObservedQuery)

func (f unitFuncQueryObserver) ObserveQuery(ctx context.Context, o ObservedQuery) { f(ctx, o) }

// TestObserveQueryByteMetrics checks that the observer sees uncompressed body
// sizes, excluding frame and segment overhead, for each protocol version.
func TestObserveQueryByteMetrics(t *testing.T) {
	for _, proto := range []byte{protoVersion4, protoVersion5} {
		t.Run(fmt.Sprintf("v%d", proto), func(t *testing.T) {
			srv := NewTestServer(t, proto, context.Background())
			defer srv.Stop()
			db, err := newTestSession(protoVersion(proto), srv.Address)
			require.NoError(t, err)
			defer db.Close()

			var observed ObservedQuery
			observer := unitFuncQueryObserver(func(_ context.Context, o ObservedQuery) { observed = o })
			require.NoError(t, db.Query("void").Observer(observer).Exec())

			require.Positive(t, observed.BytesTx)
			require.Equal(t, int64(4), observed.BytesRx) // resultKindVoid
		})
	}
}

func TestSegmentWriter_MultipleFrames(t *testing.T) {
	server, client, err := tcpConnPair()
	require.NoError(t, err)
	defer server.Close()
	defer client.Close()

	sw := newSegmentWriter(client, time.Second*10, time.Microsecond*400, make(chan struct{}), nil)
	go func() {
		_, err := sw.writeContext(context.Background(), []byte("one"))
		require.NoError(t, err)
	}()

	go func() {
		_, err := sw.writeContext(context.Background(), []byte("two"))
		require.NoError(t, err)
	}()

	readCh := make(chan []byte)
	go func() {
		defer close(readCh)
		segmentCodec := newSegmentCodec(nil)
		body, isSelfContained, err := decodeSegment(&segmentCodec, server)
		require.NoError(t, err)
		require.True(t, isSelfContained)
		readCh <- body
	}()

	select {
	case result := <-readCh:
		// Order of frames is not guaranteed, so we need to check both possible orders
		if !assert.ObjectsAreEqual([]byte("onetwo"), result) && !assert.ObjectsAreEqual([]byte("twoone"), result) {
			t.Fatal("Expected to read 'onetwo' or 'twoone', but got: ", string(result))
		}
	case <-time.After(time.Second * 5):
		t.Fatal("Timed out waiting for segment to be read")
	}
}

// recordingDeadlineWriter captures deadline writer writes for assertions.
type recordingDeadlineWriter struct {
	mu              sync.Mutex
	recordedBuffers [][]byte
	returnErr       error
}

func (r *recordingDeadlineWriter) SetWriteDeadline(t time.Time) error {
	return nil
}

func (r *recordingDeadlineWriter) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.returnErr != nil {
		return 0, r.returnErr
	}
	recorded := append([]byte(nil), p...)
	r.recordedBuffers = append(r.recordedBuffers, recorded)
	return len(p), nil
}

func createTestSegmentWriter(writer deadlineWriter) (*segmentWriter, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	segmentWriter := newSegmentWriter(writer, time.Second*10, 10*time.Millisecond, ctx.Done(), nil)
	return segmentWriter, cancel
}

// writeToSegmentWriterOrderedlyAndWait writes frames to the segment writer
// in the exact order and waits for all frames to be written.
func writeToSegmentWriterOrderedlyAndWait(t *testing.T, sw *segmentWriter, frames [][]byte) {
	scheduled := make(chan struct{}, len(frames))
	errorCh := make(chan error, len(frames))
	for i, frame := range frames {
		go func(idx int, frame []byte) {
			scheduled <- struct{}{}
			n, err := sw.writeContext(context.Background(), frame)
			errorCh <- err
			if err == nil {
				require.Equal(t, len(frame), n, "frame index %d", idx)
			}
		}(i, frame)
		<-scheduled
	}

	// Iterating not over the errorCh to not block
	for i := 0; i < len(frames); i++ {
		require.NoError(t, <-errorCh)
	}

	close(scheduled)
	close(errorCh)
}

func decodeSegmentFromBytes(t *testing.T, data []byte) ([]byte, bool) {
	t.Helper()
	codec := newSegmentCodec(nil)
	payload, selfContained, err := decodeSegment(&codec, bytes.NewReader(data))
	require.NoError(t, err)
	return payload, selfContained
}

// buildTestFrame builds a test frame with exact length
func buildTestFrame(t *testing.T, length int) []byte {
	t.Helper()
	framer := newFramer(nil, protoVersion5, GlobalTypes)
	framer.buf = make([]byte, length)
	require.NoError(t, framer.finish())
	return framer.buf
}

func buildResponseTestFrame(t *testing.T, length int) []byte {
	t.Helper()
	framer := newFramer(nil, protoVersion5, GlobalTypes)
	framer.buf = make([]byte, length)
	framer.writeHeader(0, opResult, 0)
	framer.writeInt(resultKindVoid)
	// Response frame direction
	framer.buf[0] = protoVersion5 | protoDirectionMask
	framer.buf = framer.buf[:length]
	require.NoError(t, framer.finish())
	return framer.buf
}

func Test_segmentWriter_writeContext(t *testing.T) {
	t.Run("context canceled before enqueue", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		ctx, ctxCancel := context.WithCancel(context.Background())
		// Cancel the context before the write is enqueued.
		ctxCancel()

		n, err := sw.writeContext(ctx, []byte("test"))
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 0, n)
	})

	t.Run("connection closed before enqueue", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, stop := createTestSegmentWriter(rec)
		// calling stop stops the segment writer.
		stop()

		n, err := sw.writeContext(context.Background(), []byte("test"))
		require.ErrorIs(t, err, ErrConnectionClosed)
		assert.Equal(t, 0, n)
	})

	t.Run("success write small frame", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		testData := []byte("test")

		n, err := sw.writeContext(context.Background(), testData)
		require.NoError(t, err)
		require.Equal(t, len(testData), n)
		require.Len(t, rec.recordedBuffers, 1)

		payload, selfContained := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		require.True(t, selfContained)
		require.Equal(t, testData, payload)
	})

	t.Run("success write multiple frames", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		testFrame1 := []byte("test1")
		testFrame2 := []byte("test2")
		writeToSegmentWriterOrderedlyAndWait(t, sw, [][]byte{testFrame1, testFrame2})

		// Expected a single segment with the two frames concatenated.
		require.Len(t, rec.recordedBuffers, 1)

		payload, selfContained := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		require.True(t, selfContained)
		require.Equal(t, append(testFrame1, testFrame2...), payload)
	})

	t.Run("success write small frame that does not fit current segment", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		// Small enough frame to fit into a single segment
		testFrame1 := buildTestFrame(t, maxSegmentPayloadSize-50)
		// This frame doesn't fit current segment so should be written to a new one
		testFrame2 := buildTestFrame(t, 100)
		writeToSegmentWriterOrderedlyAndWait(t, sw, [][]byte{testFrame1, testFrame2})

		require.Len(t, rec.recordedBuffers, 2)

		payload1, selfContained1 := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		payload2, selfContained2 := decodeSegmentFromBytes(t, rec.recordedBuffers[1])
		// Both segment should be self-contained because they both contain a full frame
		require.True(t, selfContained1, "should be self-contained")
		require.True(t, selfContained2, "should be self-contained")
		require.Equal(t, testFrame1, payload1)
		require.Equal(t, testFrame2, payload2)
	})

	t.Run("success write big frame", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		// big enough frame to be split into multiple segments.
		testFrame := buildTestFrame(t, maxSegmentPayloadSize+10)
		n, err := sw.writeContext(context.Background(), testFrame)
		require.NoError(t, err)
		require.Equal(t, len(testFrame), n)
		require.Len(t, rec.recordedBuffers, 2)

		payload1, selfContained1 := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		payload2, selfContained2 := decodeSegmentFromBytes(t, rec.recordedBuffers[1])
		// Expected non-self-contained segments because the frame is too big to fit into a single segment.
		require.False(t, selfContained1, "should not be self-contained")
		require.False(t, selfContained2, "should not be self-contained")
		require.Equal(t, testFrame, append(payload1, payload2...))
	})

	t.Run("success write multiple big frames", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		testFrame1 := buildTestFrame(t, maxSegmentPayloadSize+10)
		testFrame2 := buildTestFrame(t, maxSegmentPayloadSize+10)
		writeToSegmentWriterOrderedlyAndWait(t, sw, [][]byte{testFrame1, testFrame2})

		require.Len(t, rec.recordedBuffers, 4)

		payload1, selfContained1 := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		payload2, selfContained2 := decodeSegmentFromBytes(t, rec.recordedBuffers[1])
		payload3, selfContained3 := decodeSegmentFromBytes(t, rec.recordedBuffers[2])
		payload4, selfContained4 := decodeSegmentFromBytes(t, rec.recordedBuffers[3])
		// Expected non-self-contained segments because the frames are too big to fit into a single segment.
		require.False(t, selfContained1, "should not be self-contained")
		require.False(t, selfContained2, "should not be self-contained")
		require.False(t, selfContained3, "should not be self-contained")
		require.False(t, selfContained4, "should not be self-contained")
		require.Equal(t, testFrame1, append(payload1, payload2...))
		require.Equal(t, testFrame2, append(payload3, payload4...))
	})

	t.Run("flush current segment before writing frame that does not fit", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		// Small enough frame to fit into a single segment
		testFrame1 := buildTestFrame(t, 50)
		// This is a big frame so it should flush the current segment before writing it.
		testFrame2 := buildTestFrame(t, maxSegmentPayloadSize+100)

		writeToSegmentWriterOrderedlyAndWait(t, sw, [][]byte{testFrame1, testFrame2})
		require.Len(t, rec.recordedBuffers, 3)

		payload1, selfContained1 := decodeSegmentFromBytes(t, rec.recordedBuffers[0])
		payload2, selfContained2 := decodeSegmentFromBytes(t, rec.recordedBuffers[1])
		payload3, selfContained3 := decodeSegmentFromBytes(t, rec.recordedBuffers[2])
		require.True(t, selfContained1, "should be self-contained")
		require.False(t, selfContained2, "should not be self-contained")
		require.False(t, selfContained3, "should not be self-contained")
		require.Equal(t, testFrame1, payload1)
		require.Equal(t, testFrame2, append(payload2, payload3...))
	})

	t.Run("failed to write segment broadcasted to all write requests", func(t *testing.T) {
		expectedErr := errors.New("test error")
		rec := &recordingDeadlineWriter{
			returnErr: expectedErr,
		}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		testFrame1 := buildTestFrame(t, 20)
		testFrame2 := buildTestFrame(t, 30)

		resultCh := make(chan writeResult, 2)

		go func() {
			n, err := sw.writeContext(context.Background(), testFrame1)
			resultCh <- writeResult{n: n, err: err}
		}()
		go func() {
			n, err := sw.writeContext(context.Background(), testFrame2)
			resultCh <- writeResult{n: n, err: err}
		}()

		for i := 0; i < 2; i++ {
			result := <-resultCh
			require.ErrorIs(t, result.err, expectedErr)
			require.Equal(t, 0, result.n)
		}
	})

	t.Run("failed to write a big frame", func(t *testing.T) {
		expectedErr := errors.New("test error")
		rec := &recordingDeadlineWriter{
			returnErr: expectedErr,
		}
		sw, cancel := createTestSegmentWriter(rec)
		defer cancel()

		testFrame := buildTestFrame(t, maxSegmentPayloadSize+100)
		n, err := sw.writeContext(context.Background(), testFrame)
		require.ErrorIs(t, err, expectedErr)
		require.Equal(t, 0, n)
	})

	t.Run("connection closed after enqueue unblocks buffered writer", func(t *testing.T) {
		rec := &recordingDeadlineWriter{}
		ctx, cancel := context.WithCancel(context.Background())
		// Large interval so the frame stays buffered (waiting for the timer)
		// until we close the writer, exercising the quit-while-pending path.
		sw := newSegmentWriter(rec, time.Hour, time.Hour, ctx.Done(), nil)

		resultCh := make(chan writeResult, 1)
		go func() {
			n, err := sw.writeContext(context.Background(), []byte("buffered"))
			resultCh <- writeResult{n: n, err: err}
		}()

		// Give the flusher a moment to receive and buffer the request before closing.
		time.Sleep(50 * time.Millisecond)
		cancel()

		select {
		case res := <-resultCh:
			require.ErrorIs(t, res.err, io.EOF)
			require.Equal(t, 0, res.n)
		case <-time.After(2 * time.Second):
			t.Fatal("writeContext hung after the connection was closed")
		}
	})
}

type recordingConnReader struct {
	readCalls                int
	buf                      *bytes.Buffer
	returnErr                error
	returnErrAfterCallsCount int

	timeout time.Duration
	// timeoutPerRead records the timeout that was in effect on every Read call.
	timeoutPerRead []time.Duration
	// readDeadlines records every deadline passed to SetReadDeadline.
	readDeadlines []time.Time
}

var _ ConnReader = (*recordingConnReader)(nil)

func (r *recordingConnReader) Read(p []byte) (n int, err error) {
	r.timeoutPerRead = append(r.timeoutPerRead, r.timeout)

	if r.returnErr != nil {
		if r.returnErrAfterCallsCount == 0 || r.readCalls == r.returnErrAfterCallsCount {
			return 0, r.returnErr
		}
	}
	r.readCalls++
	return r.buf.Read(p)
}

func (r *recordingConnReader) Close() error {
	return nil
}

func (r *recordingConnReader) Write(p []byte) (n int, err error)  { return 0, nil }
func (r *recordingConnReader) LocalAddr() net.Addr                { return nil }
func (r *recordingConnReader) RemoteAddr() net.Addr               { return nil }
func (r *recordingConnReader) SetDeadline(t time.Time) error      { return nil }
func (r *recordingConnReader) SetWriteDeadline(t time.Time) error { return nil }

func (r *recordingConnReader) SetReadDeadline(t time.Time) error {
	r.readDeadlines = append(r.readDeadlines, t)
	return nil
}

func (r *recordingConnReader) SetTimeout(timeout time.Duration) {
	r.timeout = timeout
}

func (r *recordingConnReader) GetTimeout() time.Duration {
	return r.timeout
}

func encodeSegment(t *testing.T, payload []byte, selfContained bool) []byte {
	t.Helper()
	codec := newSegmentCodec(nil)
	segment, err := codec.encode([][]byte{payload}, selfContained)
	require.NoError(t, err)
	return segment
}

func createTestConnReaderMockFromBytes(buf []byte) *recordingConnReader {
	return &recordingConnReader{
		buf:       bytes.NewBuffer(buf),
		readCalls: 0,
	}
}

// readFrameFromSegmentReader reads a frame from the segment reader and returns the frame header and body as a single buffer.
func readFrameFromSegmentReader(t *testing.T, sr *segmentReader) []byte {
	t.Helper()
	var readBuf [frameHeadSize]byte
	head, err := readHeader(sr, readBuf[:])
	require.NoError(t, err, "expected to read frame header from the segment reader")
	framer := newFramer(nil, protoVersion5, GlobalTypes)
	err = framer.readFrame(sr, &head)
	require.NoError(t, err, "expected to read frame body from the segment reader")
	// Returning the frame header and body as a single buffer
	return append(readBuf[:frameHeadSize], framer.buf[:head.length]...)
}

func Test_segmentReader_Read(t *testing.T) {
	t.Run("read a frame from a self-contained segment", func(t *testing.T) {
		payload := buildResponseTestFrame(t, 20)
		segment := encodeSegment(t, payload, true)

		r := createTestConnReaderMockFromBytes(segment)
		sr := newSegmentReader(r, newSegmentCodec(nil))

		frame := readFrameFromSegmentReader(t, sr)
		// For a single segment read segmentCodec calls Read method 3 times, so we expect 3 read calls to the underlying reader.
		require.Equal(t, 3, r.readCalls, "expected to read 3 calls to the underlying reader")
		require.Equal(t, payload, frame)
	})

	t.Run("read multiple frames from a self-contained segment", func(t *testing.T) {
		payload1 := buildResponseTestFrame(t, 20)
		payload2 := buildResponseTestFrame(t, 30)
		segment := encodeSegment(t, append(payload1, payload2...), true)

		r := createTestConnReaderMockFromBytes(segment)
		sr := newSegmentReader(r, newSegmentCodec(nil))

		frame1 := readFrameFromSegmentReader(t, sr)
		frame2 := readFrameFromSegmentReader(t, sr)

		require.Equal(t, 3, r.readCalls, "expected to read 3 calls to the underlying reader")
		require.Equal(t, payload1, frame1)
		require.Equal(t, payload2, frame2)
	})

	t.Run("read frame from a non-self-contained segment", func(t *testing.T) {
		payload := buildResponseTestFrame(t, maxSegmentPayloadSize+100)
		segment1 := encodeSegment(t, payload[:maxSegmentPayloadSize], false)
		segment2 := encodeSegment(t, payload[maxSegmentPayloadSize:], false)

		r := createTestConnReaderMockFromBytes(append(segment1, segment2...))
		sr := newSegmentReader(r, newSegmentCodec(nil))

		frame := readFrameFromSegmentReader(t, sr)
		require.Equal(t, payload, frame)
		require.Equal(t, 6, r.readCalls, "expected to read 6 calls to the underlying reader")
	})

	t.Run("unexpected self-contained segment", func(t *testing.T) {
		payload := buildResponseTestFrame(t, maxSegmentPayloadSize+100)
		segment1 := encodeSegment(t, payload[:maxSegmentPayloadSize], false)
		// Unexpected self-contained segment
		segment2 := encodeSegment(t, payload[maxSegmentPayloadSize:], true)

		r := createTestConnReaderMockFromBytes(append(segment1, segment2...))
		sr := newSegmentReader(r, newSegmentCodec(nil))

		var headerBuf [frameHeadSize]byte
		_, err := sr.Read(headerBuf[:])
		require.ErrorIs(t, err, errUnexpectedSelfContainedSegment)
	})

	t.Run("error reading from the underlying reader", func(t *testing.T) {
		expectedErr := errors.New("test error")
		r := createTestConnReaderMockFromBytes([]byte{})
		r.returnErr = expectedErr
		sr := newSegmentReader(r, newSegmentCodec(nil))

		var headerBuf [frameHeadSize]byte
		_, err := sr.Read(headerBuf[:])
		require.ErrorIs(t, err, expectedErr)
	})

	t.Run("error reading partial frame from underlying reader", func(t *testing.T) {
		payload := buildResponseTestFrame(t, maxSegmentPayloadSize+100)
		segment1 := encodeSegment(t, payload[:maxSegmentPayloadSize], false)
		segment2 := encodeSegment(t, payload[maxSegmentPayloadSize:], false)

		// The underlying reader fails while reading the second (partial) segment.
		expectedErr := errors.New("test error")

		r := createTestConnReaderMockFromBytes(append(segment1, segment2...))
		r.returnErrAfterCallsCount = 3
		r.returnErr = expectedErr
		sr := newSegmentReader(r, newSegmentCodec(nil))

		var headerBuf [frameHeadSize]byte
		_, err := sr.Read(headerBuf[:])
		require.ErrorIs(t, err, expectedErr)
		require.Equal(t, 3, r.readCalls, "expected to read 3 calls to the underlying reader")
	})
}

func Test_segmentReader_readTimeout(t *testing.T) {
	const timeout = 5 * time.Second

	t.Run("segment header is read without a timeout, its payload with one", func(t *testing.T) {
		payload := buildResponseTestFrame(t, 20)

		r := createTestConnReaderMockFromBytes(encodeSegment(t, payload, true))
		sr := newSegmentReader(r, newSegmentCodec(nil))
		sr.SetTimeout(timeout)

		frame := readFrameFromSegmentReader(t, sr)
		require.Equal(t, payload, frame)

		// The reads are, in order: segment header, payload and payload checksum.
		require.Equal(t, []time.Duration{0, timeout, timeout}, r.timeoutPerRead)
		require.Equal(t, []time.Time{{}}, r.readDeadlines,
			"expected the socket deadline to be cleared before reading the segment header")
		require.Equal(t, timeout, sr.GetTimeout(), "expected the timeout to be restored after the read")
	})

	t.Run("continuation segments of a split frame are read with a timeout", func(t *testing.T) {
		payload := buildResponseTestFrame(t, maxSegmentPayloadSize+100)
		segment1 := encodeSegment(t, payload[:maxSegmentPayloadSize], false)
		segment2 := encodeSegment(t, payload[maxSegmentPayloadSize:], false)

		r := createTestConnReaderMockFromBytes(append(segment1, segment2...))
		sr := newSegmentReader(r, newSegmentCodec(nil))
		sr.SetTimeout(timeout)

		frame := readFrameFromSegmentReader(t, sr)
		require.Equal(t, payload, frame)

		// Only the header of the first segment is read without a timeout: once the frame is known
		// to be split, the rest of it is already on its way.
		require.Equal(t, []time.Duration{0, timeout, timeout, timeout, timeout, timeout}, r.timeoutPerRead)
	})
}
