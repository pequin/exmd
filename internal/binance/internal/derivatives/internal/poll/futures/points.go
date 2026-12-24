// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package futures

import (
	"context"
	"hash/maphash"
	"slices"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/poll"
	"github.com/pequin/exmd/internal/market"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	// again is how often to ask for a point that is not there after the last of
	// appears.
	again = stamp.Time(time.Minute)

	// never is after what time a point that is not there will not come. On
	// USDⓈ-M all were there after 191 seconds, on COIN-M after 391.
	never        = 6 * time.Minute
	neverInverse = 15 * time.Minute

	mostPoints = 500
)

// appears is when to ask for a new point. It is there one to five minutes after
// its time, for every contract and kind another time.
var appears = []time.Duration{60 * time.Second, 90 * time.Second, 135 * time.Second, 185 * time.Second}

// points is the ratios of a contract of USDⓈ-M or of a pair of COIN-M.
type points struct {
	active *activity
	rows   []*poll.Row
}

func newPoints(p *Poll, k key) *points {
	now, _ := p.clock.Now()
	x := &points{active: newActivity(now)}
	if p.h.Ratios != nil {
		for _, kind := range []market.RatioKind{market.Accounts, market.TopAccounts, market.TopPositions} {
			r := &ratios{poll: p, key: k, kind: kind, active: x.active, turns: p.turns()}
			x.rows = append(x.rows, p.data.Add(k.name+" "+kind.String(), r.plan, r.ask))
		}
	}
	return x
}

// ratios is the points of one kind. They are out of date since the time of the
// first point that there should be and that we do not have.
//
// On USDⓈ-M there is no point for 5 minutes without a trade, and for TopAccounts
// and TopPositions sometimes not even with some. On COIN-M there always is. A
// point that is missing never comes after a newer one.
type ratios struct {
	poll   *Poll
	key    key
	kind   market.RatioKind
	active *activity
	turns  poll.Turns

	newest stamp.Time // the point that we have
	closed stamp.Time // up to then none will come any more
}

func (r *ratios) plan() poll.Plan {
	p := poll.Plan{Weight: r.active.recent()}
	now, ok := r.turns.Clock.Now()
	switch {
	case !ok || !r.poll.started.Load():
		return p
	case r.turns.Asked() == 0:
		p.At = time.Now()
		return p
	}
	have := max(r.newest, r.closed)
	wanted, maybe := have+step, false
	if !r.key.inverse {
		if wanted, maybe = r.active.next(have); wanted == 0 {
			// Look again when there might be a point after all, and ask once a
			// day even so.
			p.Since = r.turns.Asked()
			look := poll.Round(now, time.Duration(step)) + step + stamp.Time(appears[0])
			p.At = r.turns.At(min(look, r.turns.Asked()+stamp.Time(day)))
			return p
		}
	}
	p.Since = wanted
	at := r.turns.After(wanted, appears...)
	if first := wanted + stamp.Time(appears[0]); maybe && now >= first {
		at = r.turns.After(wanted, never) // once will do
	} else if maybe {
		at = first // by then we may know
	}
	if at == 0 {
		at = r.turns.Asked() + again
	}
	p.At = r.turns.At(at)
	return p
}

func (r *ratios) ask(ctx context.Context) (func(), error) {
	begin := r.turns.Begin()
	limit := mostPoints
	if r.newest != 0 {
		// One more than are missing: another may appear in the meantime.
		limit = min(limit, int((begin-r.newest)/step)+1)
	}
	list, err := r.poll.common(r.key.inverse).Ratios(ctx, r.kind, r.key.name, 0, limit)
	if err != nil {
		return nil, err
	}
	r.turns.Done(begin)
	list = slices.DeleteFunc(list, func(x market.Ratio) bool { return x.Time <= r.newest })
	if len(list) > 0 {
		r.newest = list[len(list)-1].Time
	}
	late := never
	if r.key.inverse {
		late = neverInverse
	}
	r.closed = max(r.closed, poll.Round(begin-stamp.Time(late), time.Duration(step)))
	if len(list) == 0 {
		return nil, nil
	}
	return func() { r.poll.h.Ratios(list) }, nil
}

// parts is what the index of a pair is made of. That is asked for once a day,
// for every pair at another time.
type parts struct {
	row *poll.Row
	poll.Turns
	born stamp.Time
	last []market.Part
}

func newParts(p *Poll, inverse bool, pair string) *parts {
	x := &parts{Turns: p.turns()}
	x.born, _ = p.clock.Now()
	at := stamp.Time(maphash.String(seed, pair) % uint64(day))
	x.row = p.request.Add("index "+pair, func() poll.Plan {
		switch {
		case !p.started.Load():
			return poll.Plan{}
		case x.Asked() == 0:
			return poll.Plan{At: time.Now(), Since: x.born}
		}
		next := poll.Round(x.Asked()-at, day) + at + stamp.Time(day)
		return poll.Plan{At: x.At(next), Since: next}
	}, func(ctx context.Context) (func(), error) {
		begin := x.Begin()
		i, err := p.common(inverse).Index(ctx, pair)
		switch {
		case err != nil && poll.Refused(err):
			x.Done(begin) // it has none; whoever made the request has written that to the log
			return nil, nil
		case err != nil:
			return nil, err
		}
		x.Done(begin)
		if slices.Equal(i.Parts, x.last) {
			return nil, nil
		}
		x.last = slices.Clone(i.Parts)
		return func() { p.h.Index(i) }, nil
	})
	return x
}

var seed = maphash.MakeSeed()
