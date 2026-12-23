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
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type eventDebouncer struct {
	name   string
	timer  *time.Timer
	mu     sync.Mutex
	events []frame

	callback func([]frame)
	quit     chan struct{}

	logger StructuredLogger
}

func newEventDebouncer(name string, eventHandler func([]frame), logger StructuredLogger) *eventDebouncer {
	e := &eventDebouncer{
		name:     name,
		quit:     make(chan struct{}),
		timer:    time.NewTimer(eventDebounceTime),
		callback: eventHandler,
		logger:   logger,
	}
	e.timer.Stop()
	go e.flusher()

	return e
}

func (e *eventDebouncer) stop() {
	e.quit <- struct{}{} // sync with flusher
	close(e.quit)
}

func (e *eventDebouncer) flusher() {
	for {
		select {
		case <-e.timer.C:
			e.mu.Lock()
			e.flush()
			e.mu.Unlock()
		case <-e.quit:
			return
		}
	}
}

const (
	eventBufferSize   = 1000
	eventDebounceTime = 1 * time.Second
)

// flush must be called with mu locked
func (e *eventDebouncer) flush() {
	if len(e.events) == 0 {
		return
	}

	// if the flush interval is faster than the callback then we will end up calling
	// the callback multiple times, probably a bad idea. In this case we could drop
	// frames?
	go e.callback(e.events)
	e.events = make([]frame, 0, eventBufferSize)
}

func (e *eventDebouncer) debounce(frame frame) {
	e.mu.Lock()
	e.timer.Reset(eventDebounceTime)

	// TODO: probably need a warning to track if this threshold is too low
	if len(e.events) < eventBufferSize {
		e.events = append(e.events, frame)
	} else {
		e.logger.Warning("Event buffer full, dropping event frame.",
			NewLogFieldString("event_name", e.name), NewLogFieldStringer("frame", frame))
	}

	e.mu.Unlock()
}

func (s *Session) handleEvent(framer *framer) {
	frame, err := framer.parseFrame()
	if err != nil {
		s.logger.Error("Unable to parse event frame.", NewLogFieldError("err", err))
		return
	}

	s.logger.Debug("Handling event frame.", NewLogFieldStringer("frame", frame))

	switch f := frame.(type) {
	case *schemaChangeKeyspace, *schemaChangeFunction,
		*schemaChangeTable, *schemaChangeAggregate, *schemaChangeType:
		s.schemaDescriber.debounceRefreshSchemaMetadata()
	case *topologyChangeEventFrame, *statusChangeEventFrame:
		s.nodeEvents.debounce(frame)
	default:
		s.logger.Error("Invalid event frame.",
			NewLogFieldString("frame_type", fmt.Sprintf("%T", f)), NewLogFieldStringer("frame", f))
	}
}

// handleNodeEvent handles inbound status and topology change events.
//
// Status events are debounced by host IP; only the latest event is processed.
//
// Topology events are debounced by performing a single full topology refresh
// whenever any topology event comes in.
//
// Processing topology change events before status change events ensures
// that a NEW_NODE event is not dropped in favor of a newer UP event (which
// would itself be dropped/ignored, as the node is not yet known).
func (s *Session) handleNodeEvent(frames []frame) {
	type nodeEvent struct {
		change string
		host   net.IP
		port   int
	}

	topologyEventReceived := false
	// status change events
	sEvents := make(map[string]*nodeEvent)

	for _, frame := range frames {
		switch f := frame.(type) {
		case *topologyChangeEventFrame:
			s.logger.Info("Received topology change event.",
				NewLogFieldString("frame", strings.Join([]string{f.change, "->", f.host.String(), ":", strconv.Itoa(f.port)}, "")))
			topologyEventReceived = true
		case *statusChangeEventFrame:
			event, ok := sEvents[f.host.String()]
			if !ok {
				event = &nodeEvent{change: f.change, host: f.host, port: f.port}
				sEvents[f.host.String()] = event
			}
			event.change = f.change
		}
	}

	if topologyEventReceived && !s.cfg.Events.DisableTopologyEvents {
		s.debounceRingRefresh()
	}

	for _, f := range sEvents {
		s.logger.Info("Dispatching status change event.",
			NewLogFieldString("frame", strings.Join([]string{f.change, "->", f.host.String(), ":", strconv.Itoa(f.port)}, "")))

		// ignore events we received if they were disabled
		// see https://github.com/apache/cassandra-gocql-driver/issues/1591
		switch f.change {
		case nodeStateChangeUp:
			if !s.cfg.Events.DisableNodeStatusEvents {
				s.handleNodeUp(f.host, f.port)
			}
		case nodeStateChangeDown:
			if !s.cfg.Events.DisableNodeStatusEvents {
				s.handleNodeDown(f.host, f.port)
			}
		}
	}
}

func (s *Session) handleNodeUp(eventIp net.IP, eventPort int) {
	s.logger.Info("Node is UP.",
		NewLogFieldStringer("event_ip", eventIp), NewLogFieldInt("event_port", eventPort))

	host, ok := s.ring.hostByEventAddress(eventIp)
	if !ok {
		s.debounceRingRefresh()
		return
	}

	if s.cfg.filterHost(host) {
		return
	}

	if d := host.Version().nodeUpDelay(); d > 0 {
		time.Sleep(d)
	}
	s.startPoolFill(host)
}

func (s *Session) startPoolFill(host *HostInfo) {
	// we let the pool call handlePoolConnected to change the host state
	s.pool.addHost(host)
	s.policy.AddHost(host)
}

// handlePoolConnected marks the host of pool up once pool has connected to it.
// A pool that was closed or replaced no longer represents its host, and
// leaves the host's state alone. The policy has been told of the host when
// this returns: Session.init asks its ReadyPolicy as soon as the host's fill
// returns.
func (s *Session) handlePoolConnected(pool *hostConnPool) {
	if s.pool.markHostUp(pool) {
		s.handleNodeConnected(pool.host)
	}
}

// handlePoolDown marks the host of pool down once pool has lost every
// connection to it and failed to reconnect, if the conviction policy agrees.
// A pool that was closed or replaced leaves the host's state alone.
func (s *Session) handlePoolDown(pool *hostConnPool, err error) {
	if !s.pool.isCurrent(pool) || !s.cfg.ConvictionPolicy.AddFailure(err, pool.host) {
		return
	}
	if s.pool.removePool(pool) {
		s.markHostDown(pool.host)
	}
}

// handleNodeConnected reports host, which its pool marked up, to the host
// selection policy and the host listeners.
func (s *Session) handleNodeConnected(host *HostInfo) {
	s.logger.Debug("Pool connected to node.",
		NewLogFieldIP("host_addr", host.ConnectAddress()), NewLogFieldInt("port", host.Port()), NewLogFieldString("host_id", host.HostID()))

	if !s.cfg.filterHost(host) {
		s.policy.HostUp(host)
		s.hostListeners.OnHostUp(HostUpEvent{Host: host})
	}
}

// handleNodeDown handles a DOWN event for the node that the event names by ip.
func (s *Session) handleNodeDown(ip net.IP, port int) {
	host, ok := s.ring.hostByEventAddress(ip)
	if !ok {
		s.logger.Debug("Ignoring DOWN event for unknown node.",
			NewLogFieldIP("host_addr", ip), NewLogFieldInt("port", port))
		return
	}
	s.handleHostDown(host)
}

// handleHostDown marks host down and stops using it until it is reconnected.
func (s *Session) handleHostDown(host *HostInfo) {
	s.pool.removeHost(host.HostID())
	s.markHostDown(host)
}

// markHostDown marks host down, once its pool has been removed.
func (s *Session) markHostDown(host *HostInfo) {
	host.setState(NodeDown)

	s.logger.Warning("Node is DOWN.",
		NewLogFieldIP("host_addr", host.ConnectAddress()), NewLogFieldInt("port", host.Port()), NewLogFieldString("host_id", host.HostID()))

	if s.cfg.filterHost(host) {
		return
	}

	s.policy.HostDown(host)
	s.hostListeners.OnHostDown(HostDownEvent{Host: host})
}

const (
	nodeStateChangeUp   = "UP"
	nodeStateChangeDown = "DOWN"
)
