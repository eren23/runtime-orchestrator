package capacity

import "github.com/eren23/runtime-orchestrator/internal/core"

type Budget struct {
	ProductConnections    int `json:"product_connections"`
	APIReplicas           int `json:"api_max_replicas"`
	ControlReplicas       int `json:"control_max_replicas"`
	ExecutionReplicas     int `json:"execution_max_replicas"`
	MaintenanceReplicas   int `json:"maintenance_max_replicas"`
	LegacyReplicas        int `json:"legacy_max_replicas"`
	CombinedReplicas      int `json:"combined_max_replicas"`
	TemporalConnections   int `json:"temporal_connections"`
	VisibilityConnections int `json:"visibility_connections"`
	AdminConnections      int `json:"admin_connections"`
}

func DefaultBudget() Budget {
	return Budget{ProductConnections: 24, APIReplicas: 2, ControlReplicas: 2, ExecutionReplicas: 2, MaintenanceReplicas: 2, TemporalConnections: 16, VisibilityConnections: 4, AdminConnections: 2}
}
func (b Budget) Validate() (int, error) {
	for _, v := range []int{b.APIReplicas, b.ControlReplicas, b.ExecutionReplicas, b.MaintenanceReplicas, b.LegacyReplicas, b.CombinedReplicas} {
		if v < 0 || v > 24 {
			return 0, core.ErrInvalid
		}
	}
	n := b.APIReplicas*4 + b.ControlReplicas*2 + b.ExecutionReplicas*4 + b.MaintenanceReplicas + b.LegacyReplicas*4 + b.CombinedReplicas*7
	if b.ProductConnections < 1 || b.ProductConnections > 24 || n > b.ProductConnections || b.TemporalConnections < 1 || b.VisibilityConnections < 1 || b.AdminConnections < 1 {
		return n, core.ErrInvalid
	}
	return n, nil
}
func (b Budget) Allows(role string) bool {
	switch role {
	case "serve":
		return b.APIReplicas > 0
	case "control-worker":
		return b.ControlReplicas > 0
	case "execution-worker":
		return b.ExecutionReplicas > 0
	case "maintenance-worker":
		return b.MaintenanceReplicas > 0
	case "worker":
		return b.CombinedReplicas > 0
	}
	return true
}
