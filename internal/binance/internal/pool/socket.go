// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pool

import (
	"context"
	"time"
)

// minMessages is the least limit of messages that gap can work with.
const minMessages = 3

// Socket is the limits of one connection. It belongs to that connection: make
// a new one for the next.
type Socket struct {
	Streams  int           // how many streams it may have; 0 on a host that has none
	Request  int           // how long a message of ours may be, in bytes; 0 on a host without streams
	Load     float64       // how many bytes a second we let one connection carry; 0 likewise
	Lifetime time.Duration // after that the exchange closes it

	gap  time.Duration // between messages; 0: no limit
	turn chan struct{} // held by the one who is waiting to send
	next time.Time     // when the next message may go; owned by the holder of turn
}

// Socket returns the limits of a new connection to a host, or nil if the host
// has no WebSocket.
func (s *Set) Socket(host string) *Socket {
	l := s.hosts[host].Socket
	if l == nil {
		return nil
	}
	c := &Socket{Streams: l.Streams, Request: l.Request, Load: float64(l.Load), Lifetime: time.Duration(l.Lifetime), turn: make(chan struct{}, 1)}
	if l.Messages > 0 {
		// The exchange counts messages as they arrive. If the network stalls
		// for a whole interval, those of two intervals arrive together, and
		// they must still be within the limit, with two to spare for the Pong
		// that is sent by itself and the message at the very edge.
		c.gap = 2 * time.Duration(l.Every) / time.Duration(l.Messages-2)
	}
	return c
}

// Wait waits for the right to send one message, such as SUBSCRIBE. Those who
// wait go in the order they came.
func (c *Socket) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil || c.gap == 0 {
		return err
	}
	select {
	case c.turn <- struct{}{}:
		defer func() { <-c.turn }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if wait := time.Until(c.next); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.next = time.Now().Add(c.gap)
	return nil
}
