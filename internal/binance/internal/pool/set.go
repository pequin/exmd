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
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// All as Call.Size asks for all symbols.
const All = -1

// Call is one request: which record of the weights file it is, and the size
// that its weight depends on, the limit or the number of symbols. A dial is a
// call, too.
type Call struct {
	Host string // "fapi"
	Name string // "depth"
	Size int    // 0 if the weight does not depend on it
}

func (c Call) String() string {
	switch c.Size {
	case 0:
		return c.Host + "/" + c.Name
	case All:
		return c.Host + "/" + c.Name + "/all"
	default:
		return fmt.Sprintf("%s/%s/%d", c.Host, c.Name, c.Size)
	}
}

// Change is something that the exchange has changed and a Set has corrected in
// its files.
type Change struct {
	File     string // "weights.json" or "limits.json"
	Name     string // "fapi/depth/1000", "request/weight/1m0s"
	Old, New int    // 0: there was none, there is none
	Err      error  // a file could not be read or written; the Set works on
}

// Config is what a Set is made of.
type Config struct {
	Weights, Limits []byte // the contents of the files that come with the program

	Dir      string       // where the corrected files are kept; "": nowhere, until the end of the process
	Reserve  float64      // the share of every limit left to other processes of the same IP, from 0 to below 1
	OnChange func(Change) // may be nil; it is called without locks held, from any goroutine
}

// Set is all the pools of one venue. It is safe for concurrent use.
type Set struct {
	onChange func(Change)
	files    *files
	pools    map[string]*pool

	mu      sync.Mutex
	weights weights
	limits  limits
	sources map[string]map[string][]Window // by pool and by who told
}

// Open reads the files and makes the pools. A pool whose limits the exchange
// tells is closed until SetLimits: only service calls go through.
func Open(cfg Config) (*Set, error) {
	if cfg.Reserve < 0 || cfg.Reserve >= 1 {
		return nil, fmt.Errorf("pool: reserve %v is not from 0 to below 1", cfg.Reserve)
	}
	s := &Set{
		onChange: cfg.OnChange, files: &files{dir: cfg.Dir},
		pools: map[string]*pool{}, sources: map[string]map[string][]Window{},
	}
	if s.onChange == nil {
		s.onChange = func(Change) {}
	}
	var broken []Change
	var err error
	if s.weights, s.limits, broken, err = s.files.load(cfg.Weights, cfg.Limits); err != nil {
		return nil, err
	}
	for name, l := range s.limits {
		s.pools[name] = newPool(name, l.windows(), cfg.Reserve, l.Usage == usageReply, l.Fixed)
	}
	for _, c := range broken {
		s.onChange(c)
	}
	return s, nil
}

// Ticket is the right to make one request, now. End it with Done or Lost; what
// comes after the first of them does nothing, so "defer t.Lost()" is safe.
type Ticket struct {
	set   *Set
	call  Call
	holds []*hold
	sent  time.Time
	once  sync.Once
}

// Acquire waits for the right to make the call. The request must go out right
// after it: until Done or Lost nobody else uses the pools of the call.
//
// Errors: ErrExhausted, ErrBanned, ErrClosed, ErrTooHeavy, the error of ctx, or
// an error of a call that is not in the weights file.
func (s *Set) Acquire(ctx context.Context, call Call) (*Ticket, error) {
	s.mu.Lock()
	charges, service, err := s.weights.charges(call)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	t := &Ticket{set: s, call: call}
	// charges are in the order of the names of the pools, the same for every
	// call, so two calls never wait for each other.
	for _, c := range charges {
		h, err := s.pools[c.Pool].acquire(ctx, Cost{c.Weight, c.Raw, c.Connections}, service)
		if err != nil {
			for _, h := range t.holds {
				h.refund()
			}
			return nil, err
		}
		t.holds = append(t.holds, h)
	}
	t.sent = time.Now()
	return t, nil
}

// Done ends the request with the reply of the exchange, an error reply too.
func (t *Ticket) Done(r Reply) {
	t.once.Do(func() {
		now := time.Now()
		for _, h := range t.holds {
			// First of all: the end of a ban may be told by this clock, and
			// this may be the first reply there is.
			h.pool.clock.Observe(t.sent, now, r.Server, r.Unit)
		}
		if r.Status == statusBanned {
			t.set.ban(t.holds, &r)
		}
		for _, h := range t.holds {
			weight, ok := h.done(now, &r)
			if ok && r.Status >= 200 && r.Status < 300 {
				t.set.measured(t.call, weight)
			}
		}
	})
}

// Lost ends the request that got no reply. The exchange may have counted it,
// so its weight is taken as used.
func (t *Ticket) Lost() {
	t.once.Do(func() {
		for _, h := range t.holds {
			h.done(time.Now(), nil)
		}
	})
}

// ban stops every pool: nobody knows how far a ban reaches, and requests under
// a ban make it longer.
func (s *Set) ban(holds []*hold, r *Reply) {
	var wait time.Duration
	for _, h := range holds {
		h.pool.mu.Lock()
		wait = max(wait, h.pool.pause(r))
		h.pool.mu.Unlock()
	}
	until := time.Now().Add(wait)
	for _, p := range s.pools {
		p.ban(until)
	}
}

// SetLimits takes the limits of a pool that the exchange has told, opens the
// pool, and corrects the file. source is who told: if several hosts share the
// pool, each tells its own limits, and the lowest of every window holds.
func (s *Set) SetLimits(name, source string, windows []Window) error {
	p := s.pools[name]
	switch {
	case p == nil:
		return fmt.Errorf("pool: no pool %q", name)
	case len(windows) == 0:
		return errors.New("pool: no windows")
	}
	for _, w := range windows {
		if err := w.check(); err != nil {
			return err
		}
	}

	s.mu.Lock()
	l := s.limits[name]
	if l.Fixed {
		s.mu.Unlock()
		return fmt.Errorf("pool: the limits of %q are fixed", name)
	}
	if s.sources[name] == nil {
		s.sources[name] = map[string][]Window{}
	}
	s.sources[name][source] = slices.Clone(windows)
	now := lowest(s.sources[name])
	changes := diff(name, l.windows(), now)
	l.set(now)
	s.limits[name] = l
	// Under s.mu, so that of two calls the later one has the last word.
	p.limit(now)
	s.mu.Unlock()

	s.save(limitsFile, changes)
	return nil
}

// lowest joins what the sources tell: every window of any of them, with the
// lowest limit.
func lowest(sources map[string][]Window) []Window {
	var all []Window
	for _, source := range slices.Sorted(maps.Keys(sources)) {
		for _, w := range sources[source] {
			i := slices.IndexFunc(all, w.same)
			if i < 0 {
				all = append(all, w)
			} else {
				all[i].Limit = min(all[i].Limit, w.Limit)
			}
		}
	}
	return all
}

// diff is what has changed from old to now.
func diff(pool string, old, now []Window) (changes []Change) {
	label := func(w Window) string { return fmt.Sprintf("%s/%s/%v", pool, w.Kind, w.Every) }
	for _, w := range now {
		before := 0
		if i := slices.IndexFunc(old, w.same); i >= 0 {
			before = old[i].Limit
		}
		if before != w.Limit {
			changes = append(changes, Change{File: limitsFile, Name: label(w), Old: before, New: w.Limit})
		}
	}
	for _, w := range old {
		if !slices.ContainsFunc(now, w.same) {
			changes = append(changes, Change{File: limitsFile, Name: label(w), Old: w.Limit})
		}
	}
	return changes
}

// measured takes the weight that the exchange has charged for a call.
func (s *Set) measured(call Call, weight int) {
	s.mu.Lock()
	old, now := s.weights.measured(call, weight)
	s.mu.Unlock()
	if old != now {
		s.save(weightsFile, []Change{{File: weightsFile, Name: call.String(), Old: old, New: now}})
	}
}

// save writes a file after changes and reports them.
func (s *Set) save(name string, changes []Change) {
	if len(changes) == 0 {
		return
	}
	err := s.files.save(name, func() []byte {
		s.mu.Lock()
		defer s.mu.Unlock()
		if name == weightsFile {
			return s.weights.encode()
		}
		return s.limits.encode()
	})
	for _, c := range changes {
		c.Err = err
		s.onChange(c)
	}
}
