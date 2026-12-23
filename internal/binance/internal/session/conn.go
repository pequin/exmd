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

package session

import (
	"errors"
	"sync"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/journal"
)

// Conn is one connection of a Session. Its methods do not wait for anything
// and may be called from anywhere, after its end as well.
type Conn struct {
	session *Session
	ws      *wscl.WebSocket
	socket  *pool.Socket
	opened  time.Time
	until   time.Time // when to replace it

	ready chan struct{} // closed by Ready
	old   chan struct{} // closed by Replace
	over  chan struct{} // closed when the owner has been told of the end
	wake  chan struct{} // there is something in queue

	mu      sync.Mutex
	isReady bool
	isOld   bool
	why     string // of Replace
	queue   [][]byte
	heard   time.Time // when the exchange was heard last
	calls   int       // of the owner, on their way or waiting for their turn
	reason  error     // why we have ended it, nil if it was not us
}

// Send puts a text in the queue. It goes out in its turn, no faster than the
// exchange allows. What has not gone out when the connection ends is dropped.
func (c *Conn) Send(msg []byte) {
	c.mu.Lock()
	c.queue = append(c.queue, msg)
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Ready tells that everything works over this connection. Then the one that it
// replaces is closed. A connection that is not Ready in 30 seconds is taken for
// a bad one.
func (c *Conn) Ready() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.isReady {
		c.isReady = true
		close(c.ready)
	}
}

// Replace opens another connection. This one goes on until that is Ready. why
// is for the log.
func (c *Conn) Replace(why string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.isOld {
		c.isOld, c.why = true, why
		close(c.old)
	}
}

// Fail ends the connection now, because it is of no use. Another one is opened.
func (c *Conn) Fail(err error) {
	c.because(err)
	_ = c.ws.Abort()
}

// because sets the reason of the end, unless there is one.
func (c *Conn) because(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reason == nil {
		c.reason = err
	}
}

// end closes the connection in good order and waits until the owner knows.
func (c *Conn) end(err error) {
	c.because(err)
	_ = c.ws.Disconnect()
	<-c.over
}

// delay is the pause before the next attempt after this connection.
func (c *Conn) delay(before time.Duration) time.Duration {
	if time.Since(c.opened) >= good {
		return 0
	}
	return longer(before)
}

// call calls the owner, one call at a time over all connections. As long as it
// waits or runs, the connection does not count as silent: we do not listen.
func (c *Conn) call(f func()) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()

	c.session.turn <- struct{}{}
	f()
	<-c.session.turn

	c.mu.Lock()
	c.calls--
	c.heard = time.Now()
	c.mu.Unlock()
}

func (c *Conn) hear() {
	c.mu.Lock()
	c.heard = time.Now()
	c.mu.Unlock()
}

// wait tells the owner of the end.
func (c *Conn) wait() {
	err := c.ws.Wait()
	c.mu.Lock()
	if c.reason != nil {
		err = c.reason
	}
	c.mu.Unlock()
	if err != ErrReplaced && err != ErrClosed {
		c.session.log.Warn(journal.Lost, journal.Reason, reasonOf(err), journal.Err, err, "lived", time.Since(c.opened))
	}
	c.call(func() { c.session.owner.Closed(c, err) })
	close(c.over)
}

// reasonOf tells the ends of connections apart for the log.
func reasonOf(err error) string {
	_, shut := errors.AsType[*wscl.CloseError](err)
	switch {
	case err == ErrSilent:
		return "silent"
	case err == ErrNotReady:
		return "not ready"
	case shut:
		return "closed by the exchange"
	case errors.Is(err, wscl.ErrConnectionLost):
		return "broken"
	default:
		return "given up"
	}
}

// send sends the queue.
func (c *Conn) send() {
	for {
		c.mu.Lock()
		var msg []byte
		if len(c.queue) > 0 {
			msg, c.queue = c.queue[0], c.queue[1:]
		}
		c.mu.Unlock()
		if msg == nil {
			select {
			case <-c.wake:
				continue
			case <-c.over:
				return
			}
		}
		if c.socket.Wait(c.session.ctx) != nil {
			return
		}
		if err := c.ws.Send.Text(msg); err != nil {
			c.Fail(err)
			return
		}
	}
}

// watch ends the connection if it is silent or does not get ready.
func (c *Conn) watch() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var asked time.Time // when the last Ping went out
	for {
		select {
		case <-c.over:
			return
		case <-tick.C:
		}
		c.mu.Lock()
		heard, called, ready := c.heard, c.calls > 0, c.isReady
		c.mu.Unlock()
		switch {
		case !ready && time.Since(c.opened) >= readyIn:
			c.Fail(ErrNotReady)
			return
		case called || time.Since(heard) < quiet:
		case !asked.After(heard):
			if c.socket.Wait(c.session.ctx) != nil {
				return
			}
			_ = c.ws.Send.Ping(nil)
			asked = time.Now()
		case time.Since(asked) >= answer:
			c.Fail(ErrSilent)
			return
		}
	}
}
