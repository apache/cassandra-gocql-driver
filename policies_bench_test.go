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
	"net"
	"strconv"
	"testing"
)

// newBenchTokenAwarePolicy returns a token-aware policy over six Murmur3 hosts
// in two datacenters, with a keyspace replicated three times in each.
func newBenchTokenAwarePolicy(tb testing.TB, opts ...func(*tokenAwareHostPolicy)) (HostSelectionPolicy, *internalQuery) {
	tb.Helper()
	const keyspace = "bench"

	policy := TokenAwareHostPolicy(DCAwareRoundRobinPolicy("local"), opts...)
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }

	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "NetworkTopologyStrategy",
		StrategyOptions: map[string]interface{}{
			"class":  "NetworkTopologyStrategy",
			"local":  3,
			"remote": 3,
		},
	}
	keyspaceMeta.placementStrategy = getStrategy(keyspaceMeta, nopLoggerSingleton)
	// Like the session's schema describer, return the same snapshot every time.
	schema := &schemaMeta{keyspaceMeta: map[string]*KeyspaceMetadata{keyspace: keyspaceMeta}}
	policyInternal.getSchemaMeta = func() *schemaMeta { return schema }

	for i := 0; i < 6; i++ {
		dc := "local"
		if i%2 == 1 {
			dc = "remote"
		}
		policy.AddHost(&HostInfo{
			hostId:         strconv.Itoa(i),
			connectAddress: net.IPv4(10, 0, 0, byte(i+1)),
			tokens:         []string{strconv.FormatInt(int64(i-3)*3_000_000_000_000_000_000, 10)},
			dataCenter:     dc,
		})
	}
	policy.SetPartitioner("Murmur3Partitioner")

	query := &Query{}
	query.getKeyspace = func() string { return keyspace }
	query.RoutingKey([]byte("routing-key"))
	return policy, newInternalQuery(query, nil)
}

func BenchmarkTokenAwareHostPolicyPick(b *testing.B) {
	b.Run("first", func(b *testing.B) {
		policy, qry := newBenchTokenAwarePolicy(b)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if policy.Pick(qry)() == nil {
				b.Fatal("no host picked")
			}
		}
	})

	b.Run("first shuffled", func(b *testing.B) {
		policy, qry := newBenchTokenAwarePolicy(b, ShuffleReplicas())
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if policy.Pick(qry)() == nil {
				b.Fatal("no host picked")
			}
		}
	})

	b.Run("all", func(b *testing.B) {
		policy, qry := newBenchTokenAwarePolicy(b, NonLocalReplicasFallback())
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			next := policy.Pick(qry)
			n := 0
			for host := next(); host != nil; host = next() {
				n++
			}
			if n != 6 {
				b.Fatalf("picked %d hosts, want 6", n)
			}
		}
	})
}
