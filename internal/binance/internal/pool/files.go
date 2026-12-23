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
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	weightsFile = "weights.json"
	limitsFile  = "limits.json"
)

// limits is the limits file.
type limits struct {
	Pools map[string]poolLimits `json:"pools"`
	Hosts map[string]host       `json:"hosts"`
}

type poolLimits struct {
	Usage    string       `json:"usage"`             // who counts what is used
	Fixed    bool         `json:"fixed,omitzero"`    // open from the start: the exchange does not tell these limits, or not always
	Parallel int          `json:"parallel,omitzero"` // how many may be on their way at a time; 0: one
	Windows  []fileWindow `json:"windows"`
}

const (
	usageReply = "reply" // the exchange tells in replies
	usageNone  = "none"  // it does not, or not of this pool
)

type fileWindow struct {
	Kind    Kind     `json:"kind"`
	Every   interval `json:"every"`
	Limit   int      `json:"limit"`
	Sliding bool     `json:"sliding,omitzero"`
}

// host is what is known of a host apart from the weights of its requests.
type host struct {
	Tells  map[Kind]string `json:"tells,omitzero"`  // which limits it tells, and of which pools they are
	Socket *socket         `json:"socket,omitzero"` // of a host with WebSocket
}

// socket is the limits of one connection.
type socket struct {
	Messages int      `json:"messages,omitzero"` // that we may send in every Every; 0: no limit
	Every    interval `json:"every,omitzero"`
	Streams  int      `json:"streams,omitzero"`
	Request  int      `json:"request,omitzero"` // bytes in one message of ours, of a host with streams
	Load     int      `json:"load,omitzero"`    // bytes a second that a connection is planned for, of a host with streams
	Lifetime interval `json:"lifetime"`
}

func (h host) check(pools map[string]poolLimits) error {
	for kind, name := range h.Tells {
		if p, ok := pools[name]; !ok || !p.counts(kind) {
			return fmt.Errorf("tells %s of %q, which does not count it", kind, name)
		}
	}
	if s := h.Socket; s != nil {
		if (s.Streams > 0) != (s.Request > 0) || (s.Streams > 0) != (s.Load > 0) || s.Request < 0 || s.Load < 0 || s.Lifetime <= 0 || s.Streams < 0 || (s.Messages != 0) != (s.Every != 0) || s.Every < 0 || s.Messages != 0 && s.Messages < minMessages {
			return fmt.Errorf("invalid socket %+v", *s)
		}
	}
	return nil
}

// interval is a time.Duration written as 10s, 1m, 1h, 24h.
type interval time.Duration

func (i interval) MarshalText() ([]byte, error) {
	s := time.Duration(i).String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return []byte(s), nil
}

func (i *interval) UnmarshalText(text []byte) error {
	d, err := time.ParseDuration(string(text))
	*i = interval(d)
	return err
}

func (w Window) same(x Window) bool {
	return w.Kind == x.Kind && w.Every == x.Every && w.Sliding == x.Sliding
}

func (w Window) check() error {
	if w.Kind != Weight && w.Kind != Raw && w.Kind != Connections || w.Every <= 0 || w.Limit <= 0 {
		return fmt.Errorf("pool: invalid window %+v", w)
	}
	return nil
}

func (l poolLimits) windows() []Window {
	list := make([]Window, len(l.Windows))
	for i, w := range l.Windows {
		list[i] = Window{w.Kind, time.Duration(w.Every), w.Limit, w.Sliding}
	}
	return list
}

func (l *poolLimits) set(windows []Window) {
	l.Windows = make([]fileWindow, len(windows))
	for i, w := range windows {
		l.Windows[i] = fileWindow{w.Kind, interval(w.Every), w.Limit, w.Sliding}
	}
}

func (l poolLimits) counts(k Kind) bool {
	return slices.ContainsFunc(l.Windows, func(w fileWindow) bool { return w.Kind == k })
}

func decodeLimits(data []byte) (limits, error) {
	var l limits
	if err := json.Unmarshal(data, &l, json.RejectUnknownMembers(true)); err != nil {
		return limits{}, err
	}
	for name, p := range l.Pools {
		if p.Usage != usageReply && p.Usage != usageNone {
			return limits{}, fmt.Errorf("%s: usage %q", name, p.Usage)
		}
		// Either the exchange tells the limits and the use of them, or neither.
		if p.Parallel < 0 || p.Parallel > 1 && p.Fixed != (p.Usage == usageNone) {
			return limits{}, fmt.Errorf("%s: parallel %d", name, p.Parallel)
		}
		if len(p.Windows) == 0 {
			return limits{}, fmt.Errorf("%s: no windows", name)
		}
		for _, w := range p.windows() {
			if err := w.check(); err != nil {
				return limits{}, fmt.Errorf("%s: %w", name, err)
			}
			if p.Fixed && !w.Sliding {
				// Nobody would tell this pool the time of the exchange before
				// the first request, and it could not let the first one in.
				return limits{}, fmt.Errorf("%s: a fixed window must be sliding", name)
			}
		}
	}
	for name, h := range l.Hosts {
		if err := h.check(l.Pools); err != nil {
			return limits{}, fmt.Errorf("%s: %w", name, err)
		}
	}
	return l, nil
}

func (l limits) encode() []byte {
	return encodeParts([]string{"pools", "hosts"}, [][]byte{encode(l.Pools), encode(l.Hosts)})
}

// encodeParts puts objects made by encode into one.
func encodeParts(names []string, parts [][]byte) []byte {
	var b bytes.Buffer
	b.WriteString("{\n")
	for i, name := range names {
		part := bytes.TrimSuffix(parts[i], []byte("\n"))
		fmt.Fprintf(&b, "  %q: %s", name, bytes.ReplaceAll(part, []byte("\n"), []byte("\n  ")))
		if i < len(names)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString("}\n")
	return b.Bytes()
}

// encode writes one record a line, in order, so that people can read the file
// and compare versions of it.
func encode[V any](m map[string]V) []byte {
	var b bytes.Buffer
	b.WriteString("{\n")
	names := slices.Sorted(maps.Keys(m))
	for i, name := range names {
		line, err := json.Marshal(m[name], json.Deterministic(true))
		if err != nil { // the types above always marshal
			line = []byte("null")
		}
		fmt.Fprintf(&b, "  %q: %s", name, line)
		if i < len(names)-1 {
			b.WriteByte(',')
		}
		b.WriteByte('\n')
	}
	b.WriteString("}\n")
	return b.Bytes()
}

func (w weights) encode() []byte {
	hosts := slices.Sorted(maps.Keys(w))
	parts := make([][]byte, len(hosts))
	for i, host := range hosts {
		parts[i] = encode(w[host])
	}
	return encodeParts(hosts, parts)
}

// consistent checks that the two files are about the same hosts.
func consistent(w weights, l limits) error {
	for name := range w {
		if _, ok := l.Hosts[name]; !ok {
			return fmt.Errorf("host %q is only in %s", name, weightsFile)
		}
	}
	for name, h := range l.Hosts {
		if _, ok := w[name]; !ok {
			return fmt.Errorf("host %q is only in %s", name, limitsFile)
		}
		if (w[name][dial] != nil) != (h.Socket != nil) {
			return fmt.Errorf("host %q: want both or none of %s and socket", name, dial)
		}
	}
	return nil
}

// problem is a file that could not be read.
type problem struct {
	file string
	err  error
}

// files keeps the corrected files in a directory.
type files struct {
	dir string
	mu  sync.Mutex
}

// load reads the files of the directory. What they lack is taken from the
// files that come with the program, and so is a whole file that is absent or
// broken; a broken one is reported in problems.
func (f *files) load(ownWeights, ownLimits []byte) (w weights, l limits, problems []problem, err error) {
	if l, err = decodeLimits(ownLimits); err != nil {
		return nil, limits{}, nil, fmt.Errorf("pool: %s: %w", limitsFile, err)
	}
	if w, err = decodeWeights(ownWeights, l); err != nil {
		return nil, limits{}, nil, fmt.Errorf("pool: %s: %w", weightsFile, err)
	}
	if err = consistent(w, l); err != nil {
		return nil, limits{}, nil, fmt.Errorf("pool: %w", err)
	}
	if f.dir == "" {
		return w, l, nil, nil
	}

	kept, err := f.read(limitsFile, func(data []byte) error {
		k, err := decodeLimits(data)
		for name, p := range k.Pools {
			// Only the numbers are kept: what kind of pool it is, the program knows.
			if own, ok := l.Pools[name]; ok && own.Fixed == p.Fixed {
				own.Windows = p.Windows
				l.Pools[name] = own
			}
		}
		return err
	})
	if !kept && err != nil {
		problems = append(problems, problem{limitsFile, err})
	}
	kept, err = f.read(weightsFile, func(data []byte) error {
		k, err := decodeWeights(data, l)
		if err != nil {
			return err
		}
		for host, records := range k {
			for name, r := range records {
				if own := w[host][name]; own != nil && own.alike(r) {
					w[host][name] = r
				}
			}
		}
		return nil
	})
	if !kept && err != nil {
		problems = append(problems, problem{weightsFile, err})
	}
	return w, l, problems, nil
}

// alike reports whether r is the same record with other weights. If a new
// version of the program has other tiers or another pool, its record is right.
func (r *record) alike(x *record) bool {
	return r.Pool == x.Pool && r.Service == x.Service &&
		(r.Weight == nil) == (x.Weight == nil) && (r.Each == nil) == (x.Each == nil) &&
		(r.Max == 0) == (x.Max == 0) && (r.All == nil) == (x.All == nil) &&
		slices.EqualFunc(r.Tiers, x.Tiers, func(a, b [2]int) bool { return a[0] == b[0] }) &&
		slices.Equal(r.Charges, x.Charges)
}

func (f *files) read(name string, use func([]byte) error) (ok bool, err error) {
	data, err := os.ReadFile(filepath.Join(f.dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err == nil {
		err = use(data)
	}
	return err == nil, err
}

// save replaces a file as a whole: a reader or a crash never sees half of it.
// contents is called under the lock, so the last save has the last contents.
func (f *files) save(name string, contents func() []byte) (err error) {
	if f.dir == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := os.MkdirAll(f.dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(f.dir, name+".*.tmp")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.Remove(tmp.Name())
		}
	}()
	_, err = tmp.Write(contents())
	err = errors.Join(err, tmp.Sync(), tmp.Chmod(0o644), tmp.Close())
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(f.dir, name))
}
