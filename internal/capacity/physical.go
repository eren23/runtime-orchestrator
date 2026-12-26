package capacity

import "errors"

// ErrBusy is temporary physical/pending saturation, never financial exhaustion.
var ErrBusy = errors.New("physical admission temporarily unavailable")

type PhysicalLimits struct {
	GlobalActive, PoolActive, TenantActive, RunActive     int
	GlobalPending, PoolPending, TenantPending, RunPending int
}

func SmokePhysicalLimits() PhysicalLimits { return PhysicalLimits{4, 4, 4, 4, 8, 8, 8, 8} }
func (l PhysicalLimits) Valid() bool {
	for _, n := range []int{l.GlobalActive, l.PoolActive, l.TenantActive, l.RunActive, l.GlobalPending, l.PoolPending, l.TenantPending, l.RunPending} {
		if n < 1 || n > 10000 {
			return false
		}
	}
	return true
}
