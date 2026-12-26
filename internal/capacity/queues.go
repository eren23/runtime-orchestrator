package capacity

import (
	"crypto/sha256"
	"encoding/hex"
)

// The names keep the hashed cell prefix of the removed mixed queue.
func prefix(cell string) string {
	sum := sha256.Sum256([]byte(cell))
	return "orchestrator-" + hex.EncodeToString(sum[:16])
}
func ControlQueue(cell string) string   { return prefix(cell) + "-control-v1" }
func ExecutionQueue(cell string) string { return prefix(cell) + "-execution-v1" }
