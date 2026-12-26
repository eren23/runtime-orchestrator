package httpapi

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"io"
)

func uniqueJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var value func(int) error
	value = func(depth int) error {
		if depth > 64 {
			return core.ErrInvalid
		}
		token, e := d.Token()
		if e != nil {
			return core.ErrInvalid
		}
		delimiter, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delimiter {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				key, e := d.Token()
				if e != nil {
					return core.ErrInvalid
				}
				name, ok := key.(string)
				if !ok || seen[name] {
					return core.ErrInvalid
				}
				seen[name] = true
				if e = value(depth + 1); e != nil {
					return e
				}
			}
		case '[':
			for d.More() {
				if e = value(depth + 1); e != nil {
					return e
				}
			}
		default:
			return core.ErrInvalid
		}
		_, e = d.Token()
		return e
	}
	if e := value(0); e != nil {
		return core.ErrInvalid
	}
	if _, e := d.Token(); e != io.EOF {
		return core.ErrInvalid
	}
	return nil
}
