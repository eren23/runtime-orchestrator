package httpapi

import (
	"bytes"
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"net/http/httptest"
	"strings"
	"testing"
)

type calibrationStore struct {
	core.Store
	subject string
	raw     []byte
	scope   core.Scope
}

func TestRemovedCalibrationFieldCannotCreateRun(t *testing.T) {
	s := &calibrationStore{Store: core.NewMemory()}
	h := NewHandler(s, NewDevelopmentAuthenticator(map[string]Principal{"admin": {OrganizationID: "org", Subject: "actual-subject", Role: Admin}}))
	request := func(body string) int {
		r := httptest.NewRequest("POST", "/v1/experiments", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	if got := request(`{"id":"removed","budget":{"micros":10},"calibration_unit":"e30="}`); got != 400 {
		t.Fatalf("removed calibration selector reached create: %d", got)
	}
	if _, err := s.Get(context.Background(), core.Scope{OrganizationID: "org", ExperimentID: "removed"}); err != core.ErrNotFound {
		t.Fatal("rejected request created a run", err)
	}
	if got := request(`{"id":"ordinary","budget":{"micros":10}}`); got != 201 {
		t.Fatalf("ordinary positive control failed: %d", got)
	}
}

func (s *calibrationStore) CreateCalibrationExecution(ctx context.Context, k core.Scope, subject string, b core.Budget, l execution.Limits, raw []byte) (core.Experiment, error) {
	s.subject = subject
	s.raw = bytes.Clone(raw)
	s.scope = k
	return s.Store.Create(ctx, k, b)
}
