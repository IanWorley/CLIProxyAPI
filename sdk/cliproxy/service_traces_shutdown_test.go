package cliproxy

import (
	"context"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
)

// waitObservedManager reports when shutdown starts waiting on the dispatcher.
type waitObservedManager struct {
	*usage.Manager
	onWait func()
}

func (m waitObservedManager) Wait(ctx context.Context) error {
	m.onWait()
	return m.Manager.Wait(ctx)
}

type gatedTracePlugin struct {
	gate      chan struct{}
	mu        sync.Mutex
	delivered bool
}

func (p *gatedTracePlugin) HandleUsage(context.Context, usage.Record) {
	<-p.gate
	p.mu.Lock()
	p.delivered = true
	p.mu.Unlock()
}

func (p *gatedTracePlugin) wasDelivered() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.delivered
}

// A record published before shutdown must reach the trace plugin before the
// trace sinks close. The plugin stays blocked until shutdown either waits on
// the dispatcher or closes the traces, so an order that skips the wait always
// closes the traces with the record undelivered.
func TestShutdownDeliversPublishedUsageBeforeClosingTraces(t *testing.T) {
	manager := usage.NewManager(1)
	plugin := &gatedTracePlugin{gate: make(chan struct{})}
	openGate := sync.OnceFunc(func() { close(plugin.gate) })
	manager.Register(plugin)
	manager.Publish(context.Background(), usage.Record{RequestID: "in-flight"})

	deliveredWhenTracesClosed := false
	stopUsageThenTraces(context.Background(), waitObservedManager{Manager: manager, onWait: openGate}, true, func() {
		deliveredWhenTracesClosed = plugin.wasDelivered()
		openGate()
	})
	if !deliveredWhenTracesClosed {
		t.Fatal("trace sinks closed before the published usage record reached the trace plugin")
	}
}

// With traces off nothing needs the drain, so shutdown keeps its old behavior
// and never blocks on a slow usage plugin.
func TestShutdownWithTracesOffDoesNotWaitForUsage(t *testing.T) {
	manager := usage.NewManager(1)
	waited := false
	closed := false
	stopUsageThenTraces(context.Background(), waitObservedManager{Manager: manager, onWait: func() { waited = true }}, false, func() { closed = true })
	if waited {
		t.Fatal("shutdown waited on usage dispatch with traces off")
	}
	if !closed {
		t.Fatal("shutdown skipped closing traces")
	}
}
