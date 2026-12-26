// Package capacity contains process-local, nonblocking execution allowances.
// It never accepts durable work or waits while holding a worker slot.
package capacity

import "sync"

type Gate struct {
	mu                       sync.Mutex
	total, perTenant, active int
	tenants                  map[string]int
}

func NewGate(total, perTenant int) *Gate {
	return &Gate{total: total, perTenant: perTenant, tenants: make(map[string]int)}
}
func (g *Gate) Try(tenant string) (func(), bool) {
	g.mu.Lock()
	if g.active >= g.total || g.tenants[tenant] >= g.perTenant {
		g.mu.Unlock()
		return nil, false
	}
	g.active++
	g.tenants[tenant]++
	g.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.active--
			g.tenants[tenant]--
			if g.tenants[tenant] == 0 {
				delete(g.tenants, tenant)
			}
		})
	}, true
}
