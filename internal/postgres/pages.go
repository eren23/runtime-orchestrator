package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

type cursor struct {
	Kind, Org, Run, After string
	Sequence              uint64
}

func encode(c cursor) string { b, _ := json.Marshal(c); return base64.RawURLEncoding.EncodeToString(b) }
func decode(p core.PageRequest, kind, org, run string) (cursor, error) {
	c := cursor{Kind: kind, Org: org, Run: run}
	if p.Limit < 1 || p.Limit > 100 || len(p.Cursor) > 1024 {
		return c, core.ErrInvalid
	}
	if p.Cursor == "" {
		return c, nil
	}
	b, e := base64.RawURLEncoding.DecodeString(p.Cursor)
	if e != nil {
		return c, core.ErrInvalid
	}
	var got cursor
	if json.Unmarshal(b, &got) != nil || got.Kind != kind || got.Org != org || got.Run != run || !revision(got.Sequence) {
		return c, core.ErrInvalid
	}
	return got, nil
}
func (s *Store) List(ctx context.Context, org string, p core.PageRequest) (out core.ExperimentPage, err error) {
	if !validID(org) {
		return out, core.ErrInvalid
	}
	c, e := decode(p, "experiments", org, "")
	if e != nil {
		return out, e
	}
	rows, e := s.pool.Query(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id COLLATE \"C\">$2 ORDER BY id COLLATE \"C\" LIMIT $3", org, c.After, p.Limit+1)
	if e != nil {
		return out, e
	}
	out.Items, err = pgx.AppendRows(out.Items, rows, func(row pgx.CollectableRow) (core.Experiment, error) {
		return scanExperiment(row)
	})
	if len(out.Items) > p.Limit {
		out.Items = out.Items[:p.Limit]
		c.After = out.Items[p.Limit-1].Scope.ExperimentID
		out.Next = encode(c)
	}
	return out, err
}
func (s *Store) Events(ctx context.Context, k core.Scope, p core.PageRequest) (out core.EventPage, err error) {
	if !validScope(k) {
		return out, core.ErrInvalid
	}
	c, e := decode(p, "events", k.OrganizationID, k.ExperimentID)
	if e != nil {
		return out, e
	}
	var sequence uint64
	if e = s.pool.QueryRow(ctx, "SELECT event_sequence FROM experiments WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID).Scan(&sequence); e != nil {
		return out, dbError(e)
	}
	if c.Sequence > sequence {
		return out, core.ErrInvalid
	}
	rows, e := s.pool.Query(ctx, "SELECT sequence,kind,operation FROM events WHERE org=$1 AND run=$2 AND sequence>$3 ORDER BY sequence LIMIT $4", k.OrganizationID, k.ExperimentID, c.Sequence, p.Limit+1)
	if e != nil {
		return out, e
	}
	out.Items, err = pgx.AppendRows(out.Items, rows, func(row pgx.CollectableRow) (v core.Event, err error) {
		err = row.Scan(&v.Sequence, &v.Kind, &v.OperationID)
		return
	})
	if len(out.Items) > p.Limit {
		out.Items = out.Items[:p.Limit]
		c.Sequence = out.Items[p.Limit-1].Sequence
		out.Next = encode(c)
	}
	return out, err
}
