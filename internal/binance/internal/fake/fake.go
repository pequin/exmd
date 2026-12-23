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

// Package fake is an exchange in memory, for tests: a server of WebSocket and
// one of HTTP that can break, go silent and refuse. It works in a bubble of
// testing/synctest.
package fake

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// WebSocket is a server. Its fields are set before the first connection.
type WebSocket struct {
	// Accept answers the n-th attempt to connect, from 0 on. Status 101 lets
	// the client in, 0 breaks the connection. nil always lets it in.
	Accept func(n int) (status int, header http.Header, body string)

	Opened  func(c *Conn)             // may be nil
	Message func(c *Conn, msg []byte) // a text from the client; may be nil

	Handshake time.Duration // how long the answer to the handshake takes

	mu       sync.Mutex
	attempts []time.Time
	conns    []*Conn
}

// Attempts returns when the client tried to connect.
func (s *WebSocket) Attempts() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.attempts)
}

// Conns returns all connections there have been, the oldest first.
func (s *WebSocket) Conns() []*Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.conns)
}

// Last returns the last connection.
func (s *WebSocket) Last() *Conn {
	all := s.Conns()
	return all[len(all)-1]
}

// Conn is one connection, as the server sees it.
type Conn struct {
	N   int    // from 0 on, those that were refused not counted
	URL string // what the client has asked for: the path and the query

	conn net.Conn
	mu   sync.Mutex
	mute bool
	over bool
	lag  time.Duration
	out  []frame
	wake chan struct{}

	texts []time.Time
	pings int
}

// Dial connects to the server; it is for the option NetDialer of wscl.
func (s *WebSocket) Dial(context.Context, string, string) (net.Conn, error) {
	client, server := net.Pipe()
	s.mu.Lock()
	n := len(s.attempts)
	s.attempts = append(s.attempts, time.Now())
	s.mu.Unlock()
	go s.serve(n, server)
	return client, nil
}

func (s *WebSocket) serve(n int, conn net.Conn) {
	defer conn.Close()
	in := bufio.NewReader(conn)
	req, err := http.ReadRequest(in)
	if err != nil {
		return
	}
	time.Sleep(s.Handshake)
	status, header, body := http.StatusSwitchingProtocols, http.Header(nil), ""
	if s.Accept != nil {
		status, header, body = s.Accept(n)
	}
	if status == 0 {
		return
	}
	if header == nil {
		header = http.Header{}
	}
	header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	if status != http.StatusSwitchingProtocols {
		r := http.Response{StatusCode: status, ProtoMajor: 1, ProtoMinor: 1, Header: header, Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)), Close: true}
		_ = r.Write(conn)
		return
	}
	sum := sha1.Sum([]byte(req.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	_, err = fmt.Fprintf(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nDate: %s\r\n\r\n",
		base64.StdEncoding.EncodeToString(sum[:]), header.Get("Date"))
	if err != nil {
		return
	}

	c := &Conn{URL: req.RequestURI, conn: conn, wake: make(chan struct{}, 1)}
	s.mu.Lock()
	c.N = len(s.conns)
	s.conns = append(s.conns, c)
	s.mu.Unlock()
	go c.write()
	if s.Opened != nil {
		s.Opened(c)
	}
	for {
		op, data, err := readFrame(in)
		if err != nil {
			c.Break()
			return
		}
		if c.muted() {
			continue
		}
		switch op {
		case opText:
			c.mu.Lock()
			c.texts = append(c.texts, time.Now())
			c.mu.Unlock()
			if s.Message != nil {
				s.Message(c, data)
			}
		case opPing:
			c.mu.Lock()
			c.pings++
			c.mu.Unlock()
			c.frame(opPong, data)
		case opClose: // what is still on its way is lost
			c.mu.Lock()
			c.out, c.lag = nil, 0
			c.mu.Unlock()
			c.frame(opClose, data)
		}
	}
}

type frame struct {
	at   time.Time // when it arrives, but not before the one before it
	data []byte
}

const (
	opText  = 1
	opClose = 8
	opPing  = 9
	opPong  = 10
)

func readFrame(r io.Reader) (op byte, data []byte, err error) {
	var h [2]byte
	if _, err = io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	if h[0]&0x80 == 0 || h[1]&0x80 == 0 {
		return 0, nil, errors.New("fake: a fragment or an unmasked frame")
	}
	n := uint64(h[1] & 0x7f)
	if n >= 126 {
		ext := make([]byte, map[uint64]int{126: 2, 127: 8}[n])
		if _, err = io.ReadFull(r, ext); err != nil {
			return 0, nil, err
		}
		n = binary.BigEndian.Uint64(append(make([]byte, 8-len(ext)), ext...))
	}
	var mask [4]byte
	if _, err = io.ReadFull(r, mask[:]); err != nil {
		return 0, nil, err
	}
	data = make([]byte, n)
	if _, err = io.ReadFull(r, data); err != nil {
		return 0, nil, err
	}
	for i := range data {
		data[i] ^= mask[i%4]
	}
	return h[0] & 0xf, data, nil
}

// Send sends a text to the client.
func (c *Conn) Send(text string) { c.frame(opText, []byte(text)) }

// Ping sends a Ping.
func (c *Conn) Ping() { c.frame(opPing, nil) }

// Shut sends Close with a code, as an exchange does before it breaks off.
func (c *Conn) Shut(code uint16) { c.frame(opClose, binary.BigEndian.AppendUint16(nil, code)) }

// Break cuts the connection.
func (c *Conn) Break() {
	c.mu.Lock()
	c.over = true
	c.mu.Unlock()
	c.conn.Close()
	c.poke()
}

// Mute makes the connection dumb: nothing goes out any more, nothing is
// answered, but it is not closed. So it looks when a cable is cut.
func (c *Conn) Mute() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mute, c.out = true, nil
}

// Lag makes all that goes out from now on arrive so much later, as when the
// data comes faster than the client can take it.
func (c *Conn) Lag(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lag = d
}

func (c *Conn) muted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mute
}

// Alive reports whether the connection has not been closed by either side.
func (c *Conn) Alive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.over
}

// Texts returns when texts came from the client, and how many Pings did.
func (c *Conn) Texts() (texts []time.Time, pings int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.texts), c.pings
}

func (c *Conn) frame(op byte, data []byte) {
	f := []byte{0x80 | op}
	switch n := len(data); {
	case n < 126:
		f = append(f, byte(n))
	case n < 1<<16:
		f = binary.BigEndian.AppendUint16(append(f, 126), uint16(n))
	default:
		f = binary.BigEndian.AppendUint64(append(f, 127), uint64(n))
	}
	c.mu.Lock()
	if !c.mute && !c.over {
		c.out = append(c.out, frame{time.Now().Add(c.lag), append(f, data...)})
	}
	c.mu.Unlock()
	c.poke()
}

func (c *Conn) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Conn) write() {
	for range c.wake {
		for {
			c.mu.Lock()
			if c.over {
				c.mu.Unlock()
				return
			}
			if len(c.out) == 0 {
				c.mu.Unlock()
				break
			}
			f := c.out[0]
			c.out = c.out[1:]
			c.mu.Unlock()
			time.Sleep(time.Until(f.at))
			if _, err := c.conn.Write(f.data); err != nil {
				return
			}
		}
	}
}

// HTTP is a server of HTTP/1.1. Its fields are set before the first
// connection.
type HTTP struct {
	// Handle answers a request; n counts those of all connections from 0 on,
	// conn is the number of the connection.
	Handle func(n, conn int, r *http.Request) Answer

	Connect time.Duration // how long it takes to connect
	Refuse  func(conn int) bool

	mu       sync.Mutex
	conns    []net.Conn
	requests int
}

// Answer is what the server does with a request.
type Answer struct {
	Status int // 0: break the connection instead of an answer
	Header map[string]string
	Body   string
	Delay  time.Duration
	Close  bool // close the connection after the answer without a warning
}

// Conns returns how many connections there have been.
func (s *HTTP) Conns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Break cuts all connections.
func (s *HTTP) Break() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.Close()
	}
}

// Dial connects to the server; it is for the option NetDialer of rscl.
func (s *HTTP) Dial(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-time.After(s.Connect):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	client, server := net.Pipe()
	s.mu.Lock()
	n := len(s.conns)
	s.conns = append(s.conns, server)
	s.mu.Unlock()
	if s.Refuse != nil && s.Refuse(n) {
		return nil, errors.New("fake: refused")
	}
	go s.serve(n, server)
	return client, nil
}

func (s *HTTP) serve(conn int, c net.Conn) {
	defer c.Close()
	in := bufio.NewReader(c)
	for {
		req, err := http.ReadRequest(in)
		if err != nil {
			return
		}
		s.mu.Lock()
		n := s.requests
		s.requests++
		s.mu.Unlock()
		a := s.Handle(n, conn, req)
		time.Sleep(a.Delay)
		if a.Status == 0 {
			return
		}
		var b strings.Builder
		fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\nDate: %s\r\nContent-Length: %d\r\n", a.Status, http.StatusText(a.Status), time.Now().UTC().Format(http.TimeFormat), len(a.Body))
		for k, v := range a.Header {
			fmt.Fprintf(&b, "%s: %s\r\n", k, v)
		}
		b.WriteString("\r\n" + a.Body)
		if _, err := io.WriteString(c, b.String()); err != nil || a.Close {
			return
		}
	}
}
