package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type requestFlags struct {
	id, operation, key, kind, payload, cursor string
	agent                                     string
	revision                                  uint64
	tokens, micros                            int64
	limit                                     int
}

func (p *requestFlags) bind(f *flag.FlagSet) {
	f.StringVar(&p.agent, "agent", "", "agent identity for bounded inspection")
	f.StringVar(&p.id, "id", "", "experiment ID")
	f.StringVar(&p.operation, "operation-id", "", "stable command identity")
	f.StringVar(&p.key, "idempotency-key", "", "stable retry key")
	f.StringVar(&p.kind, "kind", "update", "update, cancel or revoke")
	f.StringVar(&p.payload, "payload", "{}", "bounded JSON object")
	f.Uint64Var(&p.revision, "revision", 0, "expected policy revision")
	f.Int64Var(&p.tokens, "budget-tokens", 0, "token cap")
	f.Int64Var(&p.micros, "budget-micros", 0, "micro-unit cap")
	f.StringVar(&p.cursor, "cursor", "", "event cursor")
	f.IntVar(&p.limit, "limit", 50, "page size 1..100")
}
func publicID(s string) bool {
	return len(s) > 0 && len(s) <= 128 && !strings.ContainsAny(s, "/\\?#\r\n")
}
func apiCall(ctx context.Context, c config, verb string, p requestFlags, out io.Writer) error {
	u, e := url.Parse(c.api)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("invalid API base URL")
	}
	ip := net.ParseIP(u.Hostname())
	local := u.Hostname() == "localhost" || ip != nil && ip.IsLoopback()
	if u.Scheme != "https" && (u.Scheme != "http" || !local) {
		return errors.New("API requires HTTPS or loopback HTTP")
	}
	if !publicID(p.id) {
		return errors.New("invalid experiment ID")
	}
	token := os.Getenv("ORCHESTRATOR_TOKEN")
	if token == "" || len(token) > 16384 || strings.ContainsAny(token, "\r\n") {
		return errors.New("API bearer token required in ORCHESTRATOR_TOKEN")
	}
	method, path := http.MethodGet, "/v1/experiments/"+url.PathEscape(p.id)
	var body []byte
	switch verb {
	case "create":
		method = http.MethodPost
		path = "/v1/experiments"
		body, _ = json.Marshal(map[string]interface{}{"id": p.id, "budget": map[string]int64{"tokens": p.tokens, "micros": p.micros}})
	case "command":
		if !publicID(p.operation) || p.key == "" || len(p.key) > 128 || len(p.payload) > 65536 {
			return errors.New("invalid command identity or payload")
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(p.payload), &obj) != nil || obj == nil {
			return errors.New("payload must be JSON object")
		}
		method = http.MethodPost
		path += "/commands"
		body, _ = json.Marshal(map[string]interface{}{"operation_id": p.operation, "idempotency_key": p.key, "kind": p.kind, "expected_revision": p.revision, "payload": json.RawMessage(p.payload)})
	case "get":
		if p.operation != "" {
			if !publicID(p.operation) {
				return errors.New("invalid operation ID")
			}
			path += "/operations/" + url.PathEscape(p.operation)
		}
	case "inspect", "events":
		suffix, query, err := p.page(verb)
		if err != nil {
			return err
		}
		path += suffix
		u.RawQuery = query
	}
	u.Path, e = url.PathUnescape(path)
	if e != nil {
		return errors.New("invalid path")
	}
	u.RawPath = path
	reqctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, e := http.NewRequestWithContext(reqctx, method, u.String(), bytes.NewReader(body))
	if e != nil {
		return errors.New("request invalid")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	hc := http.Client{Timeout: c.timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	unknown := func() error {
		if method == http.MethodGet {
			return errors.New("API read failed; service or response unavailable")
		}
		if verb == "command" {
			return fmt.Errorf("mutation outcome unknown; reconcile experiment %q operation %q, or replay the same --operation-id, --idempotency-key, --revision, --kind and --payload", p.id, p.operation)
		}
		return fmt.Errorf("mutation outcome unknown; reconcile experiment %q before replaying the identical create request", p.id)
	}
	resp, e := hc.Do(req)
	if e != nil {
		return unknown()
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 && resp.StatusCode < 600 {
		return unknown()
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	if e != nil || len(b) > 1<<20 {
		return unknown()
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errors.New("API rejected request with HTTP " + strconv.Itoa(resp.StatusCode))
	}
	if !json.Valid(b) {
		return unknown()
	}
	var v interface{}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.UseNumber()
	if decoder.Decode(&v) != nil {
		return unknown()
	}
	return json.NewEncoder(out).Encode(v)
}
func (p requestFlags) page(verb string) (string, string, error) {
	valid := p.limit >= 1 && p.limit <= 100 && len(p.cursor) <= 1024
	q := url.Values{"limit": {strconv.Itoa(p.limit)}}
	if p.cursor != "" {
		q.Set("cursor", p.cursor)
	}
	if verb == "events" {
		if !valid {
			return "", "", errors.New("invalid page")
		}
		return "/events", q.Encode(), nil
	}
	if !valid || !publicID(p.agent) {
		return "", "", errors.New("invalid inspection page")
	}
	switch p.kind {
	case "decisions", "actions":
		q.Set("view", "metadata")
	case "runtime-attempts", "gateway-attempts":
	default:
		return "", "", errors.New("invalid inspection kind")
	}
	return "/agents/" + url.PathEscape(p.agent) + "/" + p.kind, q.Encode(), nil
}
