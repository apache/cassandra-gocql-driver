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

// ConnSelectionPolicy describes how the connections to a host are organized and
// which of them should serve a request.
//
// The connections to a host are divided into slots. A server reports which slot
// a connection belongs to in the SUPPORTED options it sends during the
// handshake, for example when each of its CPU cores serves its own
// connections. The pool keeps every slot filled, and sends a request to the
// slot its HostLayout prefers.
//
// The pool owns dialing, reconnection, error handling and closing connections;
// a ConnSelectionPolicy only describes slots and preferences, so it needs no
// knowledge of the pool's state. The default is SingleSlotConnPolicy.
//
// A ConnSelectionPolicy is used for every host of a session concurrently, and
// must not be shared between sessions.
type ConnSelectionPolicy interface {
	// HostLayout returns the layout of host's connections. supported holds the
	// SUPPORTED options the server sent on a newly established connection to
	// host; it must not be modified.
	//
	// HostLayout is called when the pool establishes its first connection to
	// host, so a pool always makes one connection before it knows how many it
	// needs. It is called again with the options of any later connection that
	// does not fit the current layout (see HostLayout.SlotOf).
	HostLayout(host *HostInfo, supported map[string][]string) HostLayout
}

// HostLayout divides one host's connections into slots.
//
// The pool keeps every slot filled with ceil(NumConns/Slots()) connections. A
// connection that is established while its slot is already full is kept as a
// spare for that slot while other slots are empty, up to twice as many spares
// as the layout has slots. Spares do not serve requests; they replace lost
// connections of their slot, and are closed once every slot is full. If new
// connections keep landing in full slots, the pool stops filling and tries
// again after ClusterConfig.ReconnectInterval.
//
// Implementations must be safe for concurrent use. The pool calls
// ConnSelectionPolicy.HostLayout, Slots and SlotOf while it holds the lock
// that every new and lost connection to the host waits for, and
// PreferredSlot for every request attempt, so they must return quickly
// without blocking. They must not panic: the pool does not recover panics.
type HostLayout interface {
	// Slots returns the number of slots. It must be at least 1 and at most
	// MaxHostLayoutSlots, and must not change during the layout's lifetime.
	Slots() int

	// SlotOf returns the slot of a newly established connection, given the
	// SUPPORTED options it reported. ok is false when the connection does not
	// fit this layout, for example because the server was restarted with a
	// different number of slots. The pool then builds a new layout from this
	// connection's options, moves the existing connections into it and closes
	// those that do not fit.
	SlotOf(supported map[string][]string) (slot int, ok bool)

	// PreferredSlot returns the slot whose connections should serve req. ok is
	// false when the layout has no preference for req. The pool uses the least
	// busy connection in the preferred slot that can take another request, and
	// otherwise the least busy connection to the host.
	//
	// PreferredSlot is called for every request attempt.
	PreferredSlot(req ConnRequest) (slot int, ok bool)
}

// MaxHostLayoutSlots is the largest number of slots a HostLayout may have. A
// pool given a layout with more slots, or none, uses a single slot instead.
const MaxHostLayoutSlots = 4096

// ConnRequest describes a request whose connection is being selected.
// Accessors may be added in later versions.
type ConnRequest struct {
	stmt  ExecutableStatement
	token token
}

// Statement returns the query or batch the connection is selected for.
func (r ConnRequest) Statement() ExecutableStatement {
	return r.stmt
}

// Murmur3Token returns the token of the request's routing key when the host was
// chosen by TokenAwareHostPolicy for that token and the cluster uses the
// Murmur3Partitioner. ok is false otherwise.
func (r ConnRequest) Murmur3Token() (token int64, ok bool) {
	t, ok := r.token.(murmur3Token)
	return int64(t), ok
}

func newConnRequest(selected SelectedHost, stmt ExecutableStatement) ConnRequest {
	req := ConnRequest{stmt: stmt}
	if replica, ok := selected.(*tokenSelectedHost); ok {
		req.token = replica.iter.token
	}
	return req
}

// SingleSlotConnPolicy returns the default ConnSelectionPolicy, which treats all
// connections to a host as interchangeable: every host has a single slot, and
// each request uses the least busy connection.
func SingleSlotConnPolicy() ConnSelectionPolicy {
	return singleSlotConnPolicy{}
}

type singleSlotConnPolicy struct{}

func (singleSlotConnPolicy) HostLayout(*HostInfo, map[string][]string) HostLayout {
	return singleSlotLayout{}
}

type singleSlotLayout struct{}

func (singleSlotLayout) Slots() int                             { return 1 }
func (singleSlotLayout) SlotOf(map[string][]string) (int, bool) { return 0, true }
func (singleSlotLayout) PreferredSlot(ConnRequest) (int, bool)  { return 0, false }
