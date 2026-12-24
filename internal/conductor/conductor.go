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

// Package conductor keeps the work that the module makes for itself from
// getting in the way of the data.
//
// Streams move between connections, connections are replaced, second copies are
// opened. Each of these is a load of its own, and a burst of trading comes on
// all markets and all exchanges at the same moment: just when everybody would
// like to move. There is one Conductor for the whole process, and whoever is
// going to do such a thing asks it first. It lets one do it at a time, the most
// urgent first and in turn between the exchanges, and in a burst it lets only
// that through which saves data. Second copies are opened as long as hardly any
// connection is behind; when all is calm, several at a time and next to anything
// else, since a stream with one copy is a stream at risk.
//
// It also watches the machine. If the processor or the memory runs short, it
// says so (Tight), and those who can do with less let go of it.
package conductor

import (
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/pequin/exmd/internal/journal"
)

// Priority is what an action is for, the most urgent first.
type Priority int

const (
	Rescue  Priority = iota // a stream has no copy left: data is being lost now
	Refill                  // ask for what has been missed
	Relieve                 // a connection falls behind, or will
	Restore                 // open the second copy, or open it again
	Replace                 // replace a connection before the exchange closes it
	Settle                  // a stream has become quiet: back to a shared connection
	priorities
)

func (p Priority) String() string {
	return [...]string{"rescue", "refill", "relieve", "restore", "replace", "settle"}[p]
}

// State is how things are.
type State int

const (
	Calm  State = iota
	Burst       // much more data than usual, or many connections fall behind
	Tight       // the processor or the memory of the machine runs short
)

func (s State) String() string { return [...]string{"calm", "burst", "tight"}[s] }

const (
	tick = 250 * time.Millisecond

	// lease is how long an action may take. After that the next one goes, so
	// that one who has forgotten to say done does not stop the rest.
	lease = 45 * time.Second

	// together is how many second copies may be on their way at once.
	together = 4

	// A pause after every action, so that its load can be seen before the next.
	// Those that go together do not begin together either.
	pause      = 250 * time.Millisecond
	pauseBurst = time.Second

	// quietFor is how long all must be well before a burst counts as over.
	quietFor = time.Minute

	// It is a burst if for floodFor seconds there is flood times the usual
	// traffic, or for delayFor seconds more than a third of the connections is
	// behind. For a second or two the traffic of a quiet market is often more
	// than twice the usual. A connection counts for the traffic from the second
	// learned on: a new one, that we have opened ourselves, is not a burst.
	flood    = 3
	floodFor = 5
	delayFor = 2
	learned  = 60
	little   = 200_000 // bytes a second, that never are a burst
	few      = 4       // connections, of which too little can be told
)

// Conductor is the one for the whole process. Create it with New.
type Conductor struct {
	log   *slog.Logger
	probe func() shortage
	stop  chan struct{}
	done  sync.WaitGroup

	mu      sync.Mutex
	wake    chan struct{}
	members []*Member
	turn    int // the member that is asked first

	// There may be a lot to relieve at once, and meanwhile streams that have
	// lost a copy would live on the other one. So these two take turns.
	relieved bool
	running  []*request
	next     time.Time // the end of the pause
	state    State
	bad      time.Time // when something was wrong last

	connections map[*Connection]struct{}

	second  time.Time // when the traffic was looked at last
	floods  int       // seconds in a row with too much traffic
	delays  int       // and with too many connections behind
	keepsUp bool      // hardly any connection is behind now
	starved time.Time // when memory was short last, and not only the processor
}

type request struct {
	member *Member
	p      Priority
	start  func(done func())
	gone   bool
	until  time.Time // the end of its lease
}

// Member is one who asks: an exchange. Members of the same need go in turn.
type Member struct {
	c     *Conductor
	name  string
	queue [priorities][]*request
}

// New starts a conductor. log may be nil: slog.Default.
func New(log *slog.Logger) *Conductor {
	return begin(log, machine())
}

func begin(log *slog.Logger, probe func() shortage) *Conductor {
	c := &Conductor{
		log: journal.New(log), probe: probe, stop: make(chan struct{}), wake: make(chan struct{}, 1),
		connections: map[*Connection]struct{}{}, second: time.Now(),
	}
	c.done.Go(c.run)
	return c
}

// Close stops it. What is still waiting is never started.
func (c *Conductor) Close() {
	close(c.stop)
	c.done.Wait()
}

// Join adds one who asks.
func (c *Conductor) Join(name string) *Member {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := &Member{c: c, name: name}
	c.members = append(c.members, m)
	return m
}

// State returns how things are now.
func (c *Conductor) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// State returns how things are now.
func (m *Member) State() State { return m.c.State() }

// Ask puts an action in the queue and returns at once. start is called, once,
// when the action may begin; it must not wait for anything. When the action is
// over, however it has ended, call done; that may be long after start has
// returned. cancel takes back an action that has not begun.
//
// Rescue and Refill begin at once, whatever else is going on: they are what all
// this is for, and the limits of the exchange hold them back enough.
func (m *Member) Ask(p Priority, start func(done func())) (cancel func()) {
	if p <= Refill {
		start(func() {})
		return func() {}
	}
	r := &request{member: m, p: p, start: start}
	c := m.c
	c.mu.Lock()
	m.queue[p] = append(m.queue[p], r)
	c.mu.Unlock()
	c.poke()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		r.gone = true
	}
}

// Connection is what the conductor knows of one connection.
type Connection struct {
	c       *Conductor
	rate    float64
	behind  bool
	usual   float64 // bytes a second
	seconds int     // how many have gone into usual
}

// Connection adds a connection to those that are watched. Close it at its end.
func (m *Member) Connection() *Connection {
	x := &Connection{c: m.c}
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	m.c.connections[x] = struct{}{}
	return x
}

// Report tells how things are with the connection, about once a second: how
// many bytes a second come over it, and by how much it is behind.
func (x *Connection) Report(rate float64, behind time.Duration) {
	x.c.mu.Lock()
	defer x.c.mu.Unlock()
	x.rate, x.behind = rate, behind >= Behind
}

// Close forgets the connection.
func (x *Connection) Close() {
	x.c.mu.Lock()
	defer x.c.mu.Unlock()
	delete(x.c.connections, x)
}

// Behind is from when on a connection counts as falling behind.
const Behind = 300 * time.Millisecond

func (c *Conductor) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Conductor) run() {
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			c.watch(time.Now())
		case <-c.wake:
		}
		if r := c.pick(time.Now()); r != nil {
			r.start(func() { c.finish(r) })
		}
	}
}

func (c *Conductor) finish(r *request) {
	c.mu.Lock()
	if i := slices.Index(c.running, r); i >= 0 {
		c.running = slices.Delete(c.running, i, i+1)
		c.next = time.Now().Add(c.pause())
	}
	c.mu.Unlock()
	c.poke()
}

func (c *Conductor) pause() time.Duration {
	if c.state != Calm {
		return pauseBurst
	}
	return pause
}

// pick returns the action that begins now.
func (c *Conductor) pick(now time.Time) *request {
	c.mu.Lock()
	defer c.mu.Unlock()
	restores, others := 0, 0
	c.running = slices.DeleteFunc(c.running, func(r *request) bool {
		if !now.Before(r.until) {
			c.log.Warn(journal.Overdue, journal.Venue, r.member.name, "action", r.p.String(), "after", lease)
			return true
		}
		if r.p == Restore {
			restores++
		} else {
			others++
		}
		return false
	})
	if now.Before(c.next) || c.state != Calm && len(c.running) > 0 {
		return nil
	}
	last := Settle
	switch {
	case c.state != Calm && c.keepsUp && now.Sub(c.starved) >= quietFor:
		last = Restore // more copies are more than ever worth it, one after another
	case c.state != Calm:
		last = Relieve
	}
	order := [...]Priority{Relieve, Restore, Replace, Settle}
	if c.relieved {
		order[0], order[1] = Restore, Relieve
	}
	for _, p := range order {
		if p > last || p == Restore && restores >= together || p != Restore && others > 0 {
			continue
		}
		for i := range c.members {
			at := (c.turn + i) % len(c.members)
			m := c.members[at]
			for len(m.queue[p]) > 0 {
				r := m.queue[p][0]
				m.queue[p] = m.queue[p][1:]
				if r.gone {
					continue
				}
				c.turn = at + 1
				r.until = now.Add(lease)
				c.running = append(c.running, r)
				c.next = now.Add(c.pause())
				c.relieved = p == Relieve
				return r
			}
		}
	}
	return nil
}

// watch looks at the connections once a second, at the machine every time, and
// decides how things are.
func (c *Conductor) watch(now time.Time) {
	short := c.probe()
	c.mu.Lock()
	defer c.mu.Unlock()
	if now.Sub(c.second) >= time.Second {
		c.second = now
		rate, usual, behind := 0.0, 0.0, 0
		for x := range c.connections {
			if x.seconds >= learned {
				rate += x.rate
				usual += x.usual
			}
			if x.behind {
				behind++
			}
		}
		strike(&c.floods, rate > little && rate > flood*usual)
		strike(&c.delays, len(c.connections) >= few && behind*3 > len(c.connections))
		c.keepsUp = behind*10 <= len(c.connections)
		for x := range c.connections {
			x.learn(c.floods > 0)
		}
		if c.floods >= floodFor || c.delays >= delayFor {
			c.bad = now
			c.turnTo(Burst, "traffic", int(rate), "usual", int(usual), "connections", len(c.connections), "behind", behind)
		}
	}
	if short.processor || short.memory {
		c.bad = now
		if short.memory {
			c.starved = now
		}
		c.turnTo(Tight, "processor", short.processor, "memory", short.memory, "late", short.late)
	}
	if c.state != Calm && now.Sub(c.bad) >= quietFor {
		c.turnTo(Calm)
	}
}

// turnTo changes the state. A burst does not hide that the machine is short.
func (c *Conductor) turnTo(s State, why ...any) {
	if s == c.state || s == Burst && c.state == Tight {
		return
	}
	c.log.Info(journal.Load, append([]any{"from", c.state.String(), "to", s.String()}, why...)...)
	c.state = s
}

// learn takes the traffic of this second into what is usual. In a burst that
// goes slowly, but it does: if there is four times the traffic for good, that is
// usual after a minute or so.
func (x *Connection) learn(burst bool) {
	const usually, slowly = 300, 600
	x.seconds = min(x.seconds+1, usually)
	n := x.seconds
	if burst && n >= learned {
		n = slowly
	}
	x.usual += (x.rate - x.usual) / float64(n)
}

// strike counts how many times in a row something has been so.
func strike(n *int, yes bool) {
	if *n++; !yes {
		*n = 0
	}
}
