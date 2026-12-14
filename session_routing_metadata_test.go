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
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const routingMetadataTestStmt = "SELECT * FROM ks.tbl WHERE id = ?"

// routingMetadataTestServer is a fake node used to control the PREPARE request
// issued by Session.routingStatementMetadata.
type routingMetadataTestServer struct {
	srv *TestServer

	// gate holds back the response to PREPARE requests until it is closed. A
	// nil gate does not hold back anything.
	gate chan struct{}
	// started receives a value every time a PREPARE request reaches the server.
	started chan struct{}

	prepares    atomic.Int32
	failPrepare atomic.Bool
}

func newRoutingMetadataTestServer(t *testing.T, holdPrepare bool) (*routingMetadataTestServer, *Session) {
	t.Helper()

	rs := &routingMetadataTestServer{started: make(chan struct{}, 32)}
	if holdPrepare {
		rs.gate = make(chan struct{})
	}

	rs.srv = newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(srv *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opPrepare:
				rs.prepares.Add(1)
				rs.started <- struct{}{}
				if rs.gate != nil {
					select {
					case <-rs.gate:
					case <-srv.ctx.Done():
						return errors.New("server stopped")
					}
				}
				if rs.failPrepare.Load() {
					resp.writeHeader(0, opError, req.header.stream)
					resp.writeInt(0x2000) // syntax error
					resp.writeString("prepare failed on purpose")
					return nil
				}
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes(binary.BigEndian.AppendUint64(nil, 1)) // <id>
				resp.writeInt(0)                                            // <metadata> <flags>
				resp.writeInt(0)                                            // <columns_count>
				resp.writeInt(0)                                            // <pk_count>
				resp.writeInt(int32(flagGlobalTableSpec))                   // <result_metadata> <flags>
				resp.writeInt(1)                                            // <columns_count>
				resp.writeString("keyspace")
				resp.writeString("table")
				resp.writeString("col0")
				resp.writeShort(uint16(TypeBoolean))
			default:
				return fmt.Errorf("unexpected opcode %v", req.header.op)
			}
			return nil
		},
	}.newServer(t, context.Background())

	cluster := testCluster(protoVersion4, rs.srv.Address)
	cluster.NumConns = 1
	session, err := cluster.CreateSession()
	require.NoError(t, err)

	t.Cleanup(func() {
		// release the held PREPARE requests, if any, before stopping the server
		rs.release()
		session.Close()
		rs.srv.Stop()
	})

	return rs, session
}

// release lets the held PREPARE requests proceed. It is safe to call it more
// than once.
func (rs *routingMetadataTestServer) release() {
	if rs.gate == nil {
		return
	}
	select {
	case <-rs.gate:
	default:
		close(rs.gate)
	}
}

// waitForPrepare waits until a PREPARE request reaches the server.
func (rs *routingMetadataTestServer) waitForPrepare(t *testing.T) {
	t.Helper()
	select {
	case <-rs.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the PREPARE request to reach the server")
	}
}

type routingMetadataResult struct {
	meta *StatementMetadata
	err  error
}

// startRoutingMetadataLookup calls routingStatementMetadata in a new goroutine.
func startRoutingMetadataLookup(session *Session, ctx context.Context) <-chan routingMetadataResult {
	ch := make(chan routingMetadataResult, 1)
	go func() {
		meta, err := session.routingStatementMetadata(ctx, routingMetadataTestStmt, "")
		ch <- routingMetadataResult{meta: meta, err: err}
	}()
	return ch
}

func awaitRoutingMetadataResult(t *testing.T, ch <-chan routingMetadataResult) routingMetadataResult {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for routingStatementMetadata to return")
		return routingMetadataResult{}
	}
}

func routingMetadataCacheLen(session *Session) int {
	session.routingMetadataCache.mu.Lock()
	defer session.routingMetadataCache.mu.Unlock()
	return session.routingMetadataCache.lru.Len()
}

// waitForWaiters gives the goroutines started with startRoutingMetadataLookup
// time to find the inflight entry in the cache and block on it. Callers that
// are late still find the entry for as long as the lookup is held back, so
// this only makes the tests exercise the waiting path more reliably.
func waitForWaiters() {
	time.Sleep(100 * time.Millisecond)
}

// A caller that gives up must not fail the other callers waiting for the same
// lookup.
func TestRoutingStatementMetadataFirstCallerCancels(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	a := startRoutingMetadataLookup(session, ctxA)
	rs.waitForPrepare(t)

	b := startRoutingMetadataLookup(session, context.Background())
	waitForWaiters()

	cancelA()
	resA := awaitRoutingMetadataResult(t, a)
	require.ErrorIs(t, resA.err, context.Canceled)
	require.Nil(t, resA.meta)

	// the lookup is still running for B
	rs.release()
	resB := awaitRoutingMetadataResult(t, b)
	require.NoError(t, resB.err)
	require.NotNil(t, resB.meta)
	require.EqualValues(t, 1, rs.prepares.Load())

	// the result of the lookup was cached
	meta, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
	require.NoError(t, err)
	require.Same(t, resB.meta, meta)
	require.EqualValues(t, 1, rs.prepares.Load())
}

// A caller must stop waiting when its own context ends, without waiting for
// the lookup started by another caller.
func TestRoutingStatementMetadataWaiterContextEnds(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)

	a := startRoutingMetadataLookup(session, context.Background())
	rs.waitForPrepare(t)

	ctxB, cancelB := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelB()
	b := startRoutingMetadataLookup(session, ctxB)

	// the lookup is still held back by the server
	resB := awaitRoutingMetadataResult(t, b)
	require.ErrorIs(t, resB.err, context.DeadlineExceeded)
	require.Nil(t, resB.meta)

	select {
	case <-a:
		t.Fatal("the lookup should not be finished yet")
	default:
	}

	// the lookup is not affected by the waiter that left
	rs.release()
	resA := awaitRoutingMetadataResult(t, a)
	require.NoError(t, resA.err)
	require.NotNil(t, resA.meta)
	require.EqualValues(t, 1, rs.prepares.Load())
}

// A caller whose context is already done does not wait for the lookup, and
// does not prevent it from being cached for later calls.
func TestRoutingStatementMetadataContextAlreadyDone(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	meta, err := session.routingStatementMetadata(ctx, routingMetadataTestStmt, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, meta)

	rs.release()
	rs.waitForPrepare(t)

	// the lookup that was started still completes and is reused
	require.Eventually(t, func() bool {
		meta, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
		return err == nil && meta != nil
	}, 5*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 1, rs.prepares.Load())
}

// Concurrent callers share a single lookup, and so a single PREPARE request.
func TestRoutingStatementMetadataSharesOnePrepare(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)

	const callers = 8
	results := make([]<-chan routingMetadataResult, 0, callers)
	results = append(results, startRoutingMetadataLookup(session, context.Background()))
	rs.waitForPrepare(t)
	for i := 1; i < callers; i++ {
		results = append(results, startRoutingMetadataLookup(session, context.Background()))
	}
	waitForWaiters()

	rs.release()

	var first *StatementMetadata
	for i, ch := range results {
		res := awaitRoutingMetadataResult(t, ch)
		require.NoError(t, res.err, "caller %d", i)
		require.NotNil(t, res.meta, "caller %d", i)
		if first == nil {
			first = res.meta
		}
		require.Same(t, first, res.meta, "caller %d", i)
	}
	require.EqualValues(t, 1, rs.prepares.Load())
	require.Equal(t, 1, routingMetadataCacheLen(session))
}

// A successful result is cached, later calls do not look it up again.
func TestRoutingStatementMetadataSuccessIsCached(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, false)

	first, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
	require.NoError(t, err)
	require.NotNil(t, first)

	second, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
	require.NoError(t, err)
	require.Same(t, first, second)

	require.EqualValues(t, 1, rs.prepares.Load())
	require.Equal(t, 1, routingMetadataCacheLen(session))

	// a different keyspace is a different lookup
	other, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "other_ks")
	require.NoError(t, err)
	require.NotNil(t, other)
	require.NotSame(t, first, other)
	require.Equal(t, 2, routingMetadataCacheLen(session))
}

// An error from the server is returned to the callers waiting for that lookup
// but it is not cached, the next call looks the statement up again.
func TestRoutingStatementMetadataErrorIsSharedButNotCached(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)
	rs.failPrepare.Store(true)

	a := startRoutingMetadataLookup(session, context.Background())
	rs.waitForPrepare(t)
	b := startRoutingMetadataLookup(session, context.Background())
	c := startRoutingMetadataLookup(session, context.Background())
	waitForWaiters()

	rs.release()
	for name, ch := range map[string]<-chan routingMetadataResult{"a": a, "b": b, "c": c} {
		res := awaitRoutingMetadataResult(t, ch)
		require.Error(t, res.err, name)
		require.Contains(t, res.err.Error(), "prepare failed on purpose", name)
		require.Nil(t, res.meta, name)
	}
	require.EqualValues(t, 1, rs.prepares.Load())
	require.Equal(t, 0, routingMetadataCacheLen(session))

	// the next call is not poisoned by the failed lookup
	rs.failPrepare.Store(false)
	meta, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
	require.NoError(t, err)
	require.NotNil(t, meta)
	require.EqualValues(t, 2, rs.prepares.Load())
	require.Equal(t, 1, routingMetadataCacheLen(session))
}

// Closing the session while a lookup is in flight must not leave callers
// blocked or the lookup running.
func TestRoutingStatementMetadataSessionClosedDuringLookup(t *testing.T) {
	rs, session := newRoutingMetadataTestServer(t, true)

	a := startRoutingMetadataLookup(session, context.Background())
	rs.waitForPrepare(t)
	b := startRoutingMetadataLookup(session, context.Background())
	waitForWaiters()

	closed := make(chan struct{})
	go func() {
		session.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Session.Close")
	}

	// callers using a context without a deadline are released
	for name, ch := range map[string]<-chan routingMetadataResult{"a": a, "b": b} {
		res := awaitRoutingMetadataResult(t, ch)
		require.Error(t, res.err, name)
		require.Nil(t, res.meta, name)
	}

	// the failed lookup is not cached
	require.Equal(t, 0, routingMetadataCacheLen(session))

	// the goroutine that did the lookup has stopped
	require.Eventually(t, func() bool {
		buf := make([]byte, 1<<20)
		stacks := strings.ToLower(string(buf[:runtime.Stack(buf, true)]))
		// match the methods, not the names of the tests
		return !strings.Contains(stacks, "session).routingstatementmetadata(") &&
			!strings.Contains(stacks, "session).fetchroutingstatementmetadata(")
	}, 5*time.Second, 10*time.Millisecond, "goroutines of the lookup are still running")

	// calls after the session is closed fail instead of blocking
	meta, err := session.routingStatementMetadata(context.Background(), routingMetadataTestStmt, "")
	require.Error(t, err)
	require.Nil(t, meta)
	require.Equal(t, 0, routingMetadataCacheLen(session))
}
