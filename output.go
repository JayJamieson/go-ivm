package ivm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// output holds the current row for each key of a module output. Guarded by Engine.mu.
type output struct {
	name    string // "<module>/<output>"
	indexed bool
	rows    map[string]*outRow // by the key's JSON text
	subs    map[*Subscription]struct{}
}

type outRow struct {
	key   json.RawMessage
	row   json.RawMessage
	index string
}

func newOutput(name string, indexed bool) *output {
	return &output{name: name, indexed: indexed, rows: map[string]*outRow{}, subs: map[*Subscription]struct{}{}}
}

// entry is one output diff from the runtime, sent as [outputIndex, key, multiplicity, index, row].
type entry struct {
	out   int
	key   json.RawMessage
	mult  int
	index string
	row   json.RawMessage
}

func decodeEntries(s string) ([]entry, error) {
	if s == "" {
		return nil, nil
	}
	var raw [][5]json.RawMessage
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, fmt.Errorf("decode output changes: %w", err)
	}
	es := make([]entry, len(raw))
	for i, r := range raw {
		e := &es[i]
		if err := json.Unmarshal(r[0], &e.out); err != nil {
			return nil, err
		}
		e.key = r[1]
		if err := json.Unmarshal(r[2], &e.mult); err != nil {
			return nil, err
		}
		if len(r[3]) > 0 && r[3][0] == '"' {
			if err := json.Unmarshal(r[3], &e.index); err != nil {
				return nil, err
			}
		}
		e.row = r[4]
	}
	return es, nil
}

// materialize applies a module's output diffs and returns the resulting changes per output.
// Once a run's diffs are consolidated, each key must have at most one row, with
// multiplicity 1. Anything else means the view didn't key its output properly.
func materialize(outs []*output, es []entry) (map[*output][]RowChange, error) {
	if len(es) == 0 {
		return nil, nil
	}
	type keyDelta struct {
		key    json.RawMessage
		counts map[string]int // identity (index + "\x00" + row) -> multiplicity
		vals   map[string]entry
	}
	type outDelta struct {
		order []string
		keys  map[string]*keyDelta
	}
	deltas := make([]*outDelta, len(outs))
	for _, e := range es {
		if e.out < 0 || e.out >= len(outs) {
			return nil, fmt.Errorf("output index %d out of range", e.out)
		}
		d := deltas[e.out]
		if d == nil {
			d = &outDelta{keys: map[string]*keyDelta{}}
			deltas[e.out] = d
		}
		ks := string(e.key)
		kd := d.keys[ks]
		if kd == nil {
			kd = &keyDelta{key: e.key, counts: map[string]int{}, vals: map[string]entry{}}
			d.keys[ks] = kd
			d.order = append(d.order, ks)
		}
		id := e.index + "\x00" + string(e.row)
		kd.counts[id] += e.mult
		kd.vals[id] = e
	}
	result := map[*output][]RowChange{}
	for oi, d := range deltas {
		if d == nil {
			continue
		}
		o := outs[oi]
		var changes []RowChange
		for _, ks := range d.order {
			kd := d.keys[ks]
			cur := o.rows[ks]
			if cur != nil {
				id := cur.index + "\x00" + string(cur.row)
				if _, ok := kd.counts[id]; !ok {
					kd.vals[id] = entry{key: cur.key, index: cur.index, row: cur.row}
				}
				kd.counts[id]++
			}
			next, err := survivor(kd.counts, kd.vals)
			if err != nil {
				return nil, fmt.Errorf("output %s, key %s: %w", o.name, ks, err)
			}
			switch {
			case next == nil && cur != nil:
				delete(o.rows, ks)
				changes = append(changes, RowChange{Op: OpDelete, Key: cur.key, Index: cur.index})
			case next != nil && (cur == nil || cur.index != next.index || !bytes.Equal(cur.row, next.row)):
				r := &outRow{key: kd.key, row: next.row, index: next.index}
				o.rows[ks] = r
				changes = append(changes, RowChange{Op: OpUpsert, Key: r.key, Row: r.row, Index: r.index})
			}
		}
		if len(changes) > 0 {
			result[o] = changes
		}
	}
	return result, nil
}

// survivor returns the row left after consolidating counts, or nil if there is none.
func survivor(counts map[string]int, vals map[string]entry) (*entry, error) {
	var live []string
	for id, n := range counts {
		if n != 0 {
			live = append(live, id)
		}
	}
	if len(live) == 1 && counts[live[0]] == 1 {
		e := vals[live[0]]
		return &e, nil
	}
	if len(live) == 0 {
		return nil, nil
	}
	// A retraction can serialize a row with its properties in a different order from the
	// insert, so retry on a canonical form before reporting an error.
	canon := map[string]int{}
	cvals := map[string]entry{}
	for _, id := range live {
		e := vals[id]
		var v any
		if err := json.Unmarshal(e.row, &v); err != nil {
			return nil, err
		}
		b, _ := json.Marshal(v)
		cid := e.index + "\x00" + string(b)
		canon[cid] += counts[id]
		if counts[id] > 0 {
			cvals[cid] = e
		}
	}
	var rows []string
	for cid, n := range canon {
		switch {
		case n == 1:
			rows = append(rows, cid)
		case n != 0:
			return nil, fmt.Errorf("a row has multiplicity %d; outputs must hold one row per key (key them [key, row] by a unique key)", n)
		}
	}
	switch len(rows) {
	case 0:
		return nil, nil
	case 1:
		e := cvals[rows[0]]
		return &e, nil
	}
	return nil, fmt.Errorf("%d rows share the key; outputs must hold one row per key (key them [key, row] by a unique key)", len(rows))
}

// snapshotRows returns the rows sorted by index (ordered outputs) or key.
func (o *output) snapshotRows() []Row {
	rows := make([]Row, 0, len(o.rows))
	for _, r := range o.rows {
		rows = append(rows, Row{Key: r.key, Row: r.row, Index: r.index})
	}
	if o.indexed {
		slices.SortFunc(rows, func(a, b Row) int {
			if c := strings.Compare(a.Index, b.Index); c != 0 {
				return c
			}
			return compareKeys(a.Key, b.Key)
		})
	} else {
		slices.SortFunc(rows, func(a, b Row) int { return compareKeys(a.Key, b.Key) })
	}
	return rows
}

// compareKeys sorts numeric keys numerically, ahead of string keys.
func compareKeys(a, b json.RawMessage) int {
	an, bn := len(a) > 0 && a[0] != '"', len(b) > 0 && b[0] != '"'
	switch {
	case an && bn:
		x, _ := strconv.ParseFloat(string(a), 64)
		y, _ := strconv.ParseFloat(string(b), 64)
		if x < y {
			return -1
		} else if x > y {
			return 1
		}
		return 0
	case an:
		return -1
	case bn:
		return 1
	}
	return bytes.Compare(a, b)
}

// Subscription receives an output's events. Read Events until it is closed.
type Subscription struct {
	e      *Engine
	out    *output
	ch     chan Event
	buffer int
	closed bool
}

// Events returns the event channel. It is closed after a Resync, Failed or Closed event, or
// by [Subscription.Close].
func (s *Subscription) Events() <-chan Event { return s.ch }

// Close detaches the subscription and closes its channel.
func (s *Subscription) Close() {
	s.e.mu.Lock()
	defer s.e.mu.Unlock()
	s.detach()
}

// detach removes the subscription; e.mu must be held.
func (s *Subscription) detach() {
	if s.closed {
		return
	}
	s.closed = true
	if s.out != nil {
		delete(s.out.subs, s)
	}
	close(s.ch)
}

// send delivers ev without blocking; e.mu must be held. The channel is one slot bigger than
// the buffer so there's always room for the final event.
func (s *Subscription) send(ev Event) {
	if s.closed {
		return
	}
	switch ev.Kind {
	case Failed, Closed, Resync:
		s.ch <- ev
		s.detach()
		return
	}
	if len(s.ch) >= s.buffer {
		s.ch <- Event{Kind: Resync, Output: ev.Output, Offset: ev.Offset}
		s.detach()
		return
	}
	s.ch <- ev
}

// publish sends ev to every subscriber of o; e.mu must be held.
func (o *output) publish(ev Event) {
	for s := range o.subs {
		s.send(ev)
	}
}
