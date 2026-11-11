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

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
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
	conns := []*Conn{
		{streams: streams.New(protoVersion4)},
		{streams: streams.New(protoVersion4)},
		{streams: streams.New(protoVersion4)},
	}
	pool := &hostConnPool{host: &HostInfo{}, size: len(conns), conns: conns}
	for _, pos := range []uint32{1<<31 - 2, 1<<32 - 2} {
		pool.pos = pos
		for i := 0; i < 4; i++ {
			assert.NotNil(t, pool.Pick(), "pick with the round-robin counter at %d", pool.pos)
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
			pool := newHostConnPool(session, hosts[0], hosts[0].Port(), 1, "")
			defer pool.Close()

			dialer.failures.Store(tt.failures)
			dialer.attempts.Store(0)
			err = pool.connect()

			assert.Equal(t, tt.wantAttempts, dialer.attempts.Load(), "connection attempts")
			policy.mu.Lock()
			assert.Equal(t, tt.wantRetries, policy.retries, "retries waited for")
			policy.mu.Unlock()
			if tt.wantErr {
				assert.Error(t, err)
				assert.Empty(t, pool.conns)
			} else {
				assert.NoError(t, err)
				assert.Len(t, pool.conns, 1)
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
	pool := &hostConnPool{host: &HostInfo{}, size: 1, logger: nopLoggerSingleton}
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
	assert.Empty(t, pool.conns, "a closed pool holds no connections")
}
