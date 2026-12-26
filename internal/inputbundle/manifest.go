package inputbundle

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"io"
	"strings"
	"unicode/utf8"
)

type InputFile struct {
	Path string      `json:"path"`
	Ref  ArtifactRef `json:"ref"`
}
type InputManifest struct {
	Version            int         `json:"version"`
	Application        string      `json:"application"`
	ApplicationVersion string      `json:"application_version"`
	Instructions       string      `json:"instructions"`
	Files              []InputFile `json:"files"`
}

// InputBundle is trusted worker/runner material, never a child control token.
type InputBundle struct {
	Manifest []byte              `json:"manifest"`
	Files    []ResolvedInputFile `json:"files"`
}
type ResolvedInputFile struct {
	Path    string      `json:"path"`
	Ref     ArtifactRef `json:"ref"`
	Content []byte      `json:"content"`
}

// DecodeInputManifest accounts for the exact manifest encoding plus each file
// per materialized path. Reusing a ref does not discount its bytes.
func DecodeInputManifest(raw []byte) (InputManifest, error) {
	var m InputManifest
	if len(raw) > MaxInputBytes || !utf8.Valid(raw) || uniqueManifestJSON(raw) != nil {
		return m, core.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&m) != nil || m.Version != 1 || !program.SafeID(m.Application) || !program.SafeID(m.ApplicationVersion) || len(m.Instructions) > 16384 || len(m.Files) > 16 {
		return InputManifest{}, core.ErrInvalid
	}
	total := int64(len(raw))
	seen := []string{}
	for _, f := range m.Files {
		if !PortableInputPath(f.Path) || f.Ref.Validate() != nil || archiveMedia(f.Ref.MediaType) {
			return InputManifest{}, core.ErrInvalid
		}
		lower := strings.ToLower(f.Path)
		for _, p := range seen {
			if p == lower || strings.HasPrefix(lower, p+"/") || strings.HasPrefix(p, lower+"/") {
				return InputManifest{}, core.ErrInvalid
			}
		}
		seen = append(seen, lower)
		if f.Ref.Size > MaxInputBytes-total {
			return InputManifest{}, core.ErrInvalid
		}
		total += f.Ref.Size
	}
	return m, nil
}

func PortableInputPath(path string) bool {
	if len(path) == 0 || len(path) > 240 {
		return false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." || len(part) > 64 || strings.HasSuffix(part, ".") {
			return false
		}
		for _, c := range part {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.') {
				return false
			}
		}
		base := strings.ToUpper(strings.SplitN(part, ".", 2)[0])
		if base == "CON" || base == "PRN" || base == "AUX" || base == "NUL" || base == "CLOCK$" || (len(base) == 4 && (strings.HasPrefix(base, "COM") || strings.HasPrefix(base, "LPT")) && base[3] >= '0' && base[3] <= '9') {
			return false
		}
	}
	return true
}
func archiveMedia(media string) bool {
	switch media {
	case "application/zip", "application/x-tar", "application/gzip", "application/x-gzip", "application/x-bzip2", "application/x-7z-compressed", "application/x-rar-compressed", "application/vnd.rar", "application/x-xz", "inode/symlink":
		return true
	}
	return false
}

// Raw files only. Never extract, follow a link, or interpret a URL as a source.
func ValidateInputContent(ref ArtifactRef, b []byte) error {
	if ref.Validate() != nil || ref.Size != int64(len(b)) || ref.SHA256 != program.Digest(b) || archiveMedia(ref.MediaType) {
		return core.ErrInvalid
	}
	for _, magic := range [][]byte{[]byte("PK\x03\x04"), []byte("PK\x05\x06"), []byte("PK\x07\x08"), {0x1f, 0x8b}, []byte("BZh"), {0xfd, '7', 'z', 'X', 'Z', 0}, []byte("7z\xbc\xaf\x27\x1c"), []byte("Rar!\x1a\x07")} {
		if bytes.HasPrefix(b, magic) {
			return core.ErrInvalid
		}
	}
	if len(b) >= 262 && string(b[257:262]) == "ustar" {
		return core.ErrInvalid
	}
	return nil
}

func uniqueManifestJSON(raw []byte) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value func(int) error
	value = func(depth int) error {
		if depth > 8 {
			return core.ErrInvalid
		}
		token, e := d.Token()
		if e != nil {
			return e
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
					return e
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
		return e
	}
	if _, e := d.Token(); e != io.EOF {
		return core.ErrInvalid
	}
	return nil
}
