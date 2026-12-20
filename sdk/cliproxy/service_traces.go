package cliproxy

import (
	"context"
	"fmt"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/trace"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	log "github.com/sirupsen/logrus"
)

// startTraces starts the agent-trace sinks configured under
// observability.traces. They are read once at startup; changing them needs a
// restart. An enabled sink that cannot start fails startup so the operator
// never believes traces are recorded when they are not.
func startTraces(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	if err := trace.Start(cfg.Traces, logging.ResolveLogDirectory(cfg)); err != nil {
		return fmt.Errorf("cliproxy: start traces: %w", err)
	}
	return nil
}

// stopTraces writes queued trace events and closes the sinks.
func stopTraces() {
	if err := trace.Stop(); err != nil {
		log.WithError(err).Error("failed to stop trace sinks")
	}
}

// usageDispatcher is the part of the usage manager that shutdown drains.
type usageDispatcher interface {
	Stop()
	Wait(context.Context) error
}

// stopUsageThenTraces stops usage delivery. When traces run, it waits, bounded
// by ctx, until records already published reach every plugin, the trace plugin
// among them, so their events are queued before closeTraces writes and closes
// the sinks. With traces off nothing needs the drain, so it does not wait.
func stopUsageThenTraces(ctx context.Context, usageManager usageDispatcher, tracesRunning bool, closeTraces func()) {
	usageManager.Stop()
	if !tracesRunning {
		closeTraces()
		return
	}
	if err := usageManager.Wait(ctx); err != nil {
		log.WithError(err).Warn("usage records were still dispatching when the trace sinks closed")
	}
	closeTraces()
}
