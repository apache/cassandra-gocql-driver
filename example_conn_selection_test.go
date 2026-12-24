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

package gocql_test

import (
	"strconv"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// coreAwarePolicy serves requests from the connection owned by the server core
// that stores the request's partition. It assumes a server that reports the
// core serving a connection as CORE, and its number of cores as CORES, in its
// SUPPORTED options, and that splits the Murmur3 token range evenly between
// its cores.
type coreAwarePolicy struct{}

func (coreAwarePolicy) HostLayout(host *gocql.HostInfo, supported map[string][]string) gocql.HostLayout {
	cores, ok := intOption(supported, "CORES")
	if !ok || cores < 1 {
		// The server does not report cores; its connections are interchangeable.
		return gocql.SingleSlotConnPolicy().HostLayout(host, supported)
	}
	return coreLayout{cores: cores}
}

type coreLayout struct {
	cores int
}

func (l coreLayout) Slots() int {
	return l.cores
}

func (l coreLayout) SlotOf(supported map[string][]string) (int, bool) {
	if cores, ok := intOption(supported, "CORES"); !ok || cores != l.cores {
		// The server restarted with a different number of cores.
		return 0, false
	}
	return intOption(supported, "CORE")
}

func (l coreLayout) PreferredSlot(req gocql.ConnRequest) (int, bool) {
	token, ok := req.Murmur3Token()
	if !ok {
		return 0, false
	}
	// Map the token range [-2^63, 2^63) onto [0, cores).
	biased := uint64(token) ^ (1 << 63)
	hi := biased >> 32
	lo := biased & 0xffffffff
	core := (hi*uint64(l.cores) + (lo*uint64(l.cores))>>32) >> 32
	return int(core), true
}

func intOption(supported map[string][]string, key string) (int, bool) {
	values := supported[key]
	if len(values) != 1 {
		return 0, false
	}
	n, err := strconv.Atoi(values[0])
	return n, err == nil
}

// ExampleConnSelectionPolicy routes each request to the connection owned by
// the server core that stores its partition. Requests are routed by token, so
// hosts are selected by TokenAwareHostPolicy.
func ExampleConnSelectionPolicy() {
	cluster := gocql.NewCluster("192.168.1.1", "192.168.1.2", "192.168.1.3")
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	cluster.PoolConfig.ConnSelectionPolicy = coreAwarePolicy{}
	// One connection per core.
	cluster.NumConns = 1

	_ = cluster
}
