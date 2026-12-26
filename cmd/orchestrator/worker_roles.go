package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/coordination"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	"github.com/eren23/runtime-orchestrator/internal/workers"
	"go.temporal.io/sdk/client"
	"os"
	"time"
)

func runWorkerRoles(ctx context.Context, c config) error {
	setup, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	opened := []*postgres.Store{}
	defer func() {
		for _, s := range opened {
			s.Close()
		}
	}()
	open := func(lane postgres.Lane) (*postgres.Store, error) {
		s, err := postgres.OpenLane(setup, c.database, c.cell, c.generation, lane)
		if err != nil {
			return nil, errors.New("database unavailable")
		}
		opened = append(opened, s)
		if err = configureRecovery(setup, s, c.recoveryConfig); err != nil {
			return nil, errors.New("protected recovery activation unavailable")
		}
		if err = s.ConfigureCapacityBudget(setup, c.budget); err != nil {
			return nil, errors.New("SQL replica budget conflict")
		}
		if err = s.ConfigureAdmission(setup, c.maxAgents); err != nil {
			return nil, errors.New("admission configuration rejected")
		}
		if lane != postgres.ControlLane {
			if err = configureRuntime(setup, s, c); err != nil {
				return nil, runtimeRejected("runtime configuration rejected", err)
			}
			if err = s.RequireDevelopmentArtifacts(setup); err != nil {
				return nil, errors.New("database bound to the removed S3 artifact store")
			}
		}
		return s, nil
	}
	var control, execute, maintenance *postgres.Store
	var err error
	if c.role == "worker" || c.role == "control-worker" {
		control, err = open(postgres.ControlLane)
		if err != nil {
			return err
		}
	}
	if c.role == "worker" || c.role == "execution-worker" {
		execute, err = open(postgres.ExecutionLane)
		if err != nil {
			return err
		}
	}
	if c.role == "worker" || c.role == "maintenance-worker" {
		maintenance, err = open(postgres.MaintenanceLane)
		if err != nil {
			return err
		}
	}
	options, err := temporalOptions(c)
	if err != nil {
		return err
	}
	tc, err := client.DialContext(setup, options)
	if err != nil {
		return errors.New("Temporal unavailable")
	}
	defer tc.Close()
	if c.role != "maintenance-worker" {
		ledger := control
		if ledger == nil {
			ledger = execute
		}
		settings := capacity.ExecutionSettings{Slots: 16, Gate: 16}
		if execute != nil {
			if settings, err = capacity.ParseExecutionSettings(os.Getenv); err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "execution settings: slots=%d gate=%d poll=%v wait=%v\n", settings.Slots, settings.Gate, settings.Poll, settings.Wait)
		}
		gate := capacity.NewGate(settings.Gate, settings.Gate/4)
		g, err := workers.New(tc, c.cell, c.role, settings.Slots, &coordination.Activities{Store: ledger, Routes: ledger}, &execution.Activities{Store: ledger}, &execution.Activities{Store: execute, Gate: gate, Poll: settings.Poll, Wait: settings.Wait})
		if err != nil {
			return err
		}
		if err = g.Start(); err != nil {
			return errors.New("worker start failed")
		}
		defer g.Stop()
	}
	owner := fmt.Sprintf("worker-%d-%d", os.Getpid(), time.Now().UnixNano())
	loops := []func(context.Context) error{}
	if control != nil {
		command := &coordination.Dispatcher{Store: postgres.Routed{Store: control, CellID: c.cell, RoutingGeneration: c.generation}, Delivery: coordination.TemporalDelivery{Client: tc}, Owner: owner, CellID: c.cell, RoutingGeneration: c.generation, Lease: 20 * time.Second}
		activation := &execution.Dispatcher{Store: control, Client: tc, Owner: owner, CellID: c.cell, RoutingGeneration: c.generation, Lease: 20 * time.Second, DispatchOnly: true}
		loops = append(loops, command.Run, activation.Run)
	}
	if maintenance != nil {
		d := &execution.Dispatcher{Store: maintenance, Client: tc, Owner: owner, CellID: c.cell, RoutingGeneration: c.generation, Lease: 20 * time.Second}
		loops = append(loops, func(ctx context.Context) error { d.RunMaintenance(ctx); return nil })
	}
	if len(loops) == 0 {
		<-ctx.Done()
		return nil
	}
	child, stop := context.WithCancel(ctx)
	defer stop()
	results := make(chan error, len(loops))
	for _, loop := range loops {
		go func(f func(context.Context) error) { results <- f(child) }(loop)
	}
	first := <-results
	stop()
	for i := 1; i < len(loops); i++ {
		if err := <-results; first == nil {
			first = err
		}
	}
	return first
}
