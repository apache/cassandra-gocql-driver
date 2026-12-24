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
	"errors"
	"net"
	"testing"
	"time"
)

func TestAsyncSessionInit(t *testing.T) {
	// Build a 3 node cluster to test host metric mapping
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	// only build 1 of the servers so that we can test not connecting to the last
	// one
	srv := NewTestServerWithAddress(addresses[0]+":0", t, defaultProto, context.Background())
	defer srv.Stop()

	// just choose any port
	cluster := testCluster(defaultProto, srv.Address, addresses[1]+":9999", addresses[2]+":9999")
	cluster.PoolConfig.HostSelectionPolicy = SingleHostReadyPolicy(RoundRobinHostPolicy())
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// make sure the session works
	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("unexpected error from void")
	}
}

// unansweredDialer dials one address and keeps the dials to all others waiting
// until released is closed, as hosts that do not answer do.
type unansweredDialer struct {
	answers  string
	released chan struct{}
}

func (d *unansweredDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if addr == d.answers {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, addr)
	}
	select {
	case <-d.released:
		return nil, errors.New("host does not answer")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestSessionInitReturnsWhenPolicyIsReady checks that creating a session
// returns once its ReadyPolicy is ready, without waiting for the hosts that do
// not answer.
func TestSessionInitReturnsWhenPolicyIsReady(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	released := make(chan struct{})
	cluster := testCluster(defaultProto, srv.Address, "127.0.0.2:9999", "127.0.0.3:9999")
	cluster.PoolConfig.HostSelectionPolicy = SingleHostReadyPolicy(RoundRobinHostPolicy())
	cluster.Dialer = &unansweredDialer{answers: srv.Address, released: released}
	// Once released, the hosts that do not answer are given up at once.
	cluster.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 1}

	type result struct {
		session *Session
		err     error
	}
	created := make(chan result, 1)
	go func() {
		session, err := cluster.CreateSession()
		created <- result{session, err}
	}()

	var res result
	select {
	case res = <-created:
		close(released)
	case <-time.After(5 * time.Second):
		t.Error("CreateSession waited for hosts that do not answer although the policy was ready")
		close(released)
		res = <-created
	}
	if res.err != nil {
		t.Fatalf("CreateSession: %v", res.err)
	}
	res.session.Close()
}
