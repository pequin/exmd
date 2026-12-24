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
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/stamp"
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

// dial is the name of the record of a connection.
const dial = "dial"

// change is something that the exchange has changed and a Set has corrected in
// its files.
type change struct {
	file     string
	name     string // "fapi/depth/1000", "request/weight/1m0s"
	old, new int    // 0: there was none, there is none
}

// Config is what a Set is made of.
type Config struct {
	Weights, Limits []byte // the contents of the files that come with the program

	Dir     string       // where the corrected files are kept; "": nowhere, until the end of the process
	Reserve float64      // the share of every limit left to other processes of the same IP, from 0 to below 1
	Log     *slog.Logger // nil: slog.Default
}

// Set is all the pools of one venue. It is safe for concurrent use.
type Set struct {
	log     *slog.Logger
	files   *files
	pools   map[string]*pool
	hosts   map[string]host
	history history

	mu      sync.Mutex
	weights weights
	limits  limits
	sources map[string]map[string][]Window // by pool and by the host that told
}

// Open reads the files and makes the pools. A pool whose limits the exchange
// tells is closed until SetLimits: only service calls go through.
func Open(cfg Config) (*Set, error) {
	if cfg.Reserve < 0 || cfg.Reserve >= 1 {
		return nil, fmt.Errorf("pool: reserve %v is not from 0 to below 1", cfg.Reserve)
	}
	s := &Set{
		log: journal.New(cfg.Log), files: &files{dir: cfg.Dir},
		pools: map[string]*pool{}, sources: map[string]map[string][]Window{},
	}
	var problems []problem
	var err error
	if s.weights, s.limits, problems, err = s.files.load(cfg.Weights, cfg.Limits); err != nil {
		return nil, err
	}
	s.hosts = s.limits.Hosts
	for name, l := range s.limits.Pools {
		s.pools[name] = newPool(name, l.windows(), cfg.Reserve, l.Usage == usageReply, l.Fixed, l.Parallel)
	}
	for _, p := range problems {
		s.log.Error(journal.FileFailed, journal.File, p.file, journal.Action, "read", journal.Err, p.err, "used", "the file that comes with the program")
	}
	return s, nil
}

// Ticket is the right to make one request, now. End it with Done, Lost or
// Unused; what comes after the first of them does nothing, so "defer t.Lost()" is safe.
type Ticket struct {
	set   *Set
	call  Call
	holds []*hold
	sent  time.Time
	once  sync.Once
}

// Acquire waits for the right to make the call. The request must go out right
// after it: until Done or Lost it takes one of the places in the pools of the
// call, and in most pools there is only one.
//
// Errors: ErrExhausted, ErrBanned, ErrClosed, ErrTooHeavy, the error of ctx, or
// an error of a call that is not in the weights file.
func (s *Set) Acquire(ctx context.Context, call Call) (*Ticket, error) {
	return s.acquire(ctx, call, nil)
}

func (s *Set) acquire(ctx context.Context, call Call, later func() bool) (*Ticket, error) {
	s.mu.Lock()
	charges, service, err := s.weights.charges(call)
	alone := err == nil && s.weights.due(call, time.Now())
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	t := &Ticket{set: s, call: call}
	// charges are in the order of the names of the pools, the same for every
	// call, so two calls never wait for each other.
	for _, c := range charges {
		h, err := s.pools[c.Pool].acquire(ctx, Cost{c.Weight, c.Raw, c.Connections}, service, alone && s.pools[c.Pool].trusted, later)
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

// Parallel tells which pool a request draws from and how many the pool lets be
// on their way at a time; "" and 1 if the call is not known.
func (s *Set) Parallel(call Call) (name string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.weights[call.Host][call.Name]
	if r == nil || s.pools[r.Pool] == nil {
		return "", 1
	}
	return r.Pool, s.pools[r.Pool].parallel
}

// Spare waits until there is room for a call that can wait: nobody else waits for
// the pool, and with this call no more than share of its limit is used. If even,
// such calls are spread over the whole of a minute, or whatever the window is,
// instead of using up the limit at its beginning; several who wait go one after
// another.
//
// It takes nothing: make the call right after it, and only then choose what to
// ask for. While the pool is closed, or the exchange has told us to wait, Spare
// waits too. It fails only if ctx ends or the call is not known.
func (s *Set) Spare(ctx context.Context, call Call, share float64, even bool) error {
	return s.SpareBy(ctx, call, func() float64 { return share }, even)
}

// SpareBy is Spare with a share that may change while the call waits. share must
// be quick and must not use the Set.
func (s *Set) SpareBy(ctx context.Context, call Call, share func() float64, even bool) error {
	s.mu.Lock()
	charges, _, err := s.weights.charges(call)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, c := range charges {
		if err := s.pools[c.Pool].spare(ctx, Cost{c.Weight, c.Raw, c.Connections}, share, even); err != nil {
			return err
		}
	}
	return nil
}

// Banned returns a *BanError if the exchange has banned us, and nil else. Ask
// before anything else that takes long, such as to connect; whoever has a
// Ticket need not.
func (s *Set) Banned() error {
	for _, p := range s.pools {
		p.mu.Lock()
		until := p.banned
		p.mu.Unlock()
		if time.Now().Before(until) {
			return &BanError{until}
		}
	}
	return nil
}

// Now returns the time of the exchange by the clock of the pool that a call
// draws from: it is that late at least. The clock of this machine does not
// matter. ok is false until the exchange has replied to a call of this pool.
func (s *Set) Now(call Call) (now stamp.Time, ok bool) {
	s.mu.Lock()
	charges, _, err := s.weights.charges(call)
	s.mu.Unlock()
	if err != nil {
		return 0, false
	}
	now, _, ok = s.pools[charges[0].Pool].clock.Now()
	return now, ok
}

// Dial waits for the right to open a connection to a host. End the ticket with
// Done when the handshake has succeeded or has been refused.
//
// later tells whether others may go first: those of whom it says no, or who have
// none. It is asked again and again while the connection waits, so it may change
// its mind; it must be quick and must not call the Set.
func (s *Set) Dial(ctx context.Context, host string, later func() bool) (*Ticket, error) {
	return s.acquire(ctx, Call{Host: host, Name: dial}, later)
}

// Room reports whether a connection to a host that can wait, see Dial, would not
// have to: nobody else waits, and the limit leaves room for it.
func (s *Set) Room(host string) bool {
	s.mu.Lock()
	charges, _, err := s.weights.charges(Call{Host: host, Name: dial})
	s.mu.Unlock()
	if err != nil {
		return true // Dial will tell
	}
	return !slices.ContainsFunc(charges, func(c charge) bool {
		wait, _ := s.pools[c.Pool].hinders(Cost{c.Weight, c.Raw, c.Connections}, 1-kept, false)
		return wait > 0
	})
}

// Sending tells that the request goes out only now, because something had to be
// done after Acquire, such as to connect. The clock is the better for it.
func (t *Ticket) Sending() {
	t.sent = time.Now()
	for _, h := range t.holds {
		h.sent = t.sent
	}
}

// Done ends the request with the reply of the exchange, an error reply too.
func (t *Ticket) Done(r Reply) {
	t.once.Do(func() {
		now := time.Now()
		for _, h := range t.holds {
			// First of all: the end of a ban may be told by this clock, and
			// this may be the first reply there is.
			h.contradicts = h.pool.clock.Observe(t.sent, now, r.Server, r.Unit)
		}
		var ban time.Duration
		if r.Status == statusBanned {
			ban = t.set.ban(t.holds, &r)
		}
		for i, h := range t.holds {
			res := h.done(now, &r)
			if res.measured && r.Status >= 200 && r.Status < 300 {
				t.set.measured(t.call, res.weight)
			}
			t.report(h, now, &r, res, ban, i == len(t.holds)-1)
		}
	})
}

// Lost ends the request that got no reply. The exchange may have counted it,
// so its weight is taken as used.
func (t *Ticket) Lost() {
	t.once.Do(func() {
		now := time.Now()
		for _, h := range t.holds {
			t.report(h, now, &Reply{}, h.done(now, nil), 0, false)
		}
	})
}

// Unused gives the right back: the request has not gone out, and nothing is
// spent.
func (t *Ticket) Unused() {
	t.once.Do(func() {
		for _, h := range t.holds {
			h.refund()
		}
	})
}

// report remembers how a request ended in one of its pools, and writes it to
// the log. ban is how long a ban lasts, if this is one; last is whether this is
// the last pool, since a refusal is written once.
func (t *Ticket) report(h *hold, now time.Time, r *Reply, res result, ban time.Duration, last bool) {
	s := t.set
	s.history.add(ended{at: now, call: t.call, pool: h.pool.name, cost: res.cost, used: res.used, status: r.Status})

	level, event := slog.LevelDebug, journal.Request
	switch {
	case !last:
	case r.Status == statusBanned:
		level, event = slog.LevelError, journal.Banned
	case r.Status == statusTooMany:
		level, event = slog.LevelWarn, journal.TooMany
	}
	if !s.log.Enabled(context.Background(), level) {
		return
	}
	attrs := []slog.Attr{
		slog.String(journal.Host, t.call.Host), slog.String(journal.Pool, h.pool.name), slog.String(journal.Call, t.call.String()),
		slog.Int(journal.Status, r.Status), // 0: there was no reply
		slog.Int("cost", res.cost), slog.Int("expected", res.expected), slog.Int("used", res.used), slog.Int("limit", res.limit),
		slog.Duration("took", now.Sub(t.sent)),
	}
	if !r.Server.IsZero() {
		attrs = append(attrs, slog.Time(journal.Server, r.Server.Time()))
	}
	if event != journal.Request {
		attrs = append(attrs, slog.Duration("wait", max(ban, res.wait)),
			slog.Int(journal.Code, r.Code), slog.String(journal.Text, r.Text), slog.Any("recent", s.history.recent(now)))
	}
	s.log.LogAttrs(context.Background(), level, event, attrs...)
}

// ban stops every pool: nobody knows how far a ban reaches, and requests under
// a ban make it longer.
func (s *Set) ban(holds []*hold, r *Reply) time.Duration {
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
	return wait
}

// SetLimits takes the limits that a host tells in exchangeInfo, all of them,
// opens the pools they are of, and corrects the file. If several hosts tell of
// one pool, the lowest limit of every window holds.
//
// If a limit that the host is known to tell is not there, or makes no sense, the
// last one that is known stays in force: what the host has told before, else that
// of the file. That is an error in the log, but no reason to stand still. A limit
// that is not in the file is written to the log, too.
func (s *Set) SetLimits(host string, windows []Window) error {
	h, ok := s.hosts[host]
	if !ok {
		return fmt.Errorf("pool: no host %q", host)
	}
	told := map[string][]Window{}
	for _, w := range windows {
		name, ok := h.Tells[w.Kind]
		if !ok {
			s.log.Warn(journal.Unknown, journal.Host, host, "kind", w.Kind, "every", w.Every, "limit", w.Limit)
			continue
		}
		if err := w.check(); err != nil {
			s.log.Error(journal.BadLimit, journal.Host, host, journal.Code, w.Kind, "every", w.Every, "limit", w.Limit, journal.Err, err)
			continue
		}
		told[name] = append(told[name], w)
	}
	for _, kind := range slices.Sorted(maps.Keys(h.Tells)) {
		name := h.Tells[kind]
		if slices.ContainsFunc(told[name], func(w Window) bool { return w.Kind == kind }) {
			continue
		}
		known := s.known(name, host, kind)
		s.log.Error(journal.BadLimit, journal.Host, host, journal.Code, kind, journal.Err, "the exchange does not tell it", "used", fmt.Sprint(known))
		told[name] = append(told[name], known...)
	}
	for _, name := range slices.Sorted(maps.Keys(told)) {
		s.setLimits(name, host, told[name])
	}
	return nil
}

// known returns the last known limits of a kind: a host tells them, or the file.
func (s *Set) known(name, host string, kind Kind) []Window {
	s.mu.Lock()
	defer s.mu.Unlock()
	last, ok := s.sources[name][host]
	if !ok {
		last = s.limits.Pools[name].windows()
	}
	return slices.DeleteFunc(slices.Clone(last), func(w Window) bool { return w.Kind != kind })
}

func (s *Set) setLimits(name, host string, windows []Window) {
	s.mu.Lock()
	l := s.limits.Pools[name]
	if l.Fixed {
		for i := range windows {
			windows[i].Sliding = true // when it starts anew, we still do not know
		}
	}
	if s.sources[name] == nil {
		s.sources[name] = map[string][]Window{}
	}
	before := s.sources[name][host]
	if slices.Equal(before, windows) {
		s.mu.Unlock()
		return
	}
	s.sources[name][host] = windows
	now := lowest(s.sources[name])
	changes := diff(name, l.windows(), now)
	l.set(now)
	s.limits.Pools[name] = l
	// Under s.mu, so that of two calls the later one has the last word.
	s.pools[name].limit(now)
	s.mu.Unlock()

	if before == nil {
		s.log.Info(journal.Limits, journal.Host, host, journal.Pool, name, "windows", fmt.Sprint(windows))
	}
	s.save(limitsFile, changes)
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
func diff(pool string, old, now []Window) (changes []change) {
	label := func(w Window) string { return fmt.Sprintf("%s/%s/%v", pool, w.Kind, w.Every) }
	for _, w := range now {
		before := 0
		if i := slices.IndexFunc(old, w.same); i >= 0 {
			before = old[i].Limit
		}
		if before != w.Limit {
			changes = append(changes, change{limitsFile, label(w), before, w.Limit})
		}
	}
	for _, w := range old {
		if !slices.ContainsFunc(now, w.same) {
			changes = append(changes, change{limitsFile, label(w), w.Limit, 0})
		}
	}
	return changes
}

// measured takes the weight that the exchange has charged for a call.
func (s *Set) measured(call Call, weight int) {
	s.mu.Lock()
	old, now := s.weights.measured(call, weight, time.Now())
	s.mu.Unlock()
	if old != now {
		s.save(weightsFile, []change{{weightsFile, call.String(), old, now}})
	}
}

// save writes a file after changes, and the changes to the log.
func (s *Set) save(name string, changes []change) {
	if len(changes) == 0 {
		return
	}
	for _, c := range changes {
		s.log.Info(journal.Changed, journal.File, c.file, "what", c.name, "old", c.old, "new", c.new)
	}
	err := s.files.save(name, func() []byte {
		s.mu.Lock()
		defer s.mu.Unlock()
		if name == weightsFile {
			return s.weights.encode()
		}
		return s.limits.encode()
	})
	if err != nil {
		s.log.Error(journal.FileFailed, journal.File, name, journal.Action, "write", journal.Err, err)
	}
}
