package core

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"sort"
)

// Cursors bind the query scope, not authorization. Callers must authenticate
// the scope independently. Results are keyset pages, not snapshot reads.
type cursor struct {
	Kind, Org, Run, After string
	Sequence              uint64
}

func encode(c cursor) string { b, _ := json.Marshal(c); return base64.RawURLEncoding.EncodeToString(b) }
func decode(p PageRequest, kind, org, run string) (cursor, error) {
	c := cursor{Kind: kind, Org: org, Run: run}
	if p.Limit < 1 || p.Limit > 100 || len(p.Cursor) > 1024 {
		return c, ErrInvalid
	}
	if p.Cursor == "" {
		return c, nil
	}
	b, e := base64.RawURLEncoding.DecodeString(p.Cursor)
	if e != nil {
		return c, ErrInvalid
	}
	var got cursor
	if json.Unmarshal(b, &got) != nil || got.Kind != kind || got.Org != org || got.Run != run {
		return c, ErrInvalid
	}
	return got, nil
}
func (s *Memory) List(ctx context.Context, org string, p PageRequest) (ExperimentPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out ExperimentPage
	if e := ctx.Err(); e != nil {
		return out, e
	}
	if !validID(org) {
		return out, ErrInvalid
	}
	c, e := decode(p, "experiments", org, "")
	if e != nil {
		return out, e
	}
	ids := []string{}
	for k := range s.runs {
		if k.OrganizationID == org && k.ExperimentID > c.After {
			ids = append(ids, k.ExperimentID)
		}
	}
	sort.Strings(ids)
	for i, id := range ids {
		if i == p.Limit {
			c.After = ids[i-1]
			out.Next = encode(c)
			break
		}
		out.Items = append(out.Items, s.runs[Scope{org, id}].experiment)
	}
	return out, nil
}
func (s *Memory) Events(ctx context.Context, k Scope, p PageRequest) (EventPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out EventPage
	r, e := s.lookup(ctx, k)
	if e != nil {
		return out, e
	}
	c, e := decode(p, "events", k.OrganizationID, k.ExperimentID)
	if e != nil {
		return out, e
	}
	if c.Sequence > uint64(len(r.events)) {
		return out, ErrInvalid
	}
	for i := c.Sequence; i < uint64(len(r.events)); i++ {
		if len(out.Items) == p.Limit {
			c.Sequence = i
			out.Next = encode(c)
			break
		}
		v := r.events[i]
		v.Payload = clone(v.Payload)
		out.Items = append(out.Items, v)
	}
	return out, nil
}
