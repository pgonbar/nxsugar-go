package nxsugar

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jaracil/ei"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"

	"github.com/nayarsystems/nxgo/nxotel"
)

const otelScope = "github.com/nayarsystems/nxsugar-go"

var rpcOtel = nxotel.New(otelScope, nxotel.Server)

// recordWait measures how long t waited in the queue of Nexus and returns it, in
// seconds. It compares the clock of Nexus with ours: good for seconds, not for
// milliseconds. ok is false when Nexus does not say when the task was created.
func recordWait(t *Task, known bool) (seconds float64, ok bool) {
	if t.CreationTime.IsZero() {
		return 0, false
	}
	seconds = max(0, time.Since(t.CreationTime).Seconds())
	method := t.fullMethod()
	if !known {
		method = "_OTHER" // as in rpc.server.call.duration
	}
	h, err := otel.Meter(otelScope).Float64Histogram("nxsugar.tasks.wait.duration",
		metric.WithDescription("Time that a task waits in the queue before a service takes it."),
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(nxotel.DurationBuckets()...))
	if err != nil {
		otel.Handle(fmt.Errorf("nxsugar: %w", err))
		return seconds, true
	}
	h.Record(t.Ctx, seconds, metric.WithAttributes(attribute.String("rpc.method", method)))
	return seconds, true
}

// reportCapacity publishes how many tasks the service is running and how many
// it can run at once, until the returned function is called. A service that
// stays near its limit makes its callers wait, although each task is fast.
//
// nxsugar.tasks.active is only what runs when it is read, so it misses the
// tasks that start and end between two reads: nxsugar.tasks.peak has them.
//
// The threads in use do not tell this: a pull that waits for work takes one.
func (s *Service) reportCapacity() (stop func()) {
	meter := otel.Meter(otelScope)
	active, err := meter.Int64ObservableUpDownCounter("nxsugar.tasks.active",
		metric.WithDescription("Tasks that the service is running now."), metric.WithUnit("{task}"))
	if err != nil {
		otel.Handle(fmt.Errorf("nxsugar: %w", err))
		return func() {}
	}
	peak, err := meter.Int64ObservableGauge("nxsugar.tasks.peak",
		metric.WithDescription("Most tasks that the service ran at once since the previous report."), metric.WithUnit("{task}"))
	if err != nil {
		otel.Handle(fmt.Errorf("nxsugar: %w", err))
		return func() {}
	}
	limit, err := meter.Int64ObservableUpDownCounter("nxsugar.tasks.limit",
		metric.WithDescription("Most tasks that the service can run at once."), metric.WithUnit("{task}"))
	if err != nil {
		otel.Handle(fmt.Errorf("nxsugar: %w", err))
		return func() {}
	}

	// A process may have several services, each one with its own limit.
	path := metric.WithAttributes(attribute.String("nexus.path", strings.TrimSuffix(s.Path, ".")))
	stats, threads := s.stats, s.threadsSem
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(active, int64(atomic.LoadUint64(&stats.TasksRunning)), path)
		o.ObserveInt64(peak, int64(stats.takePeak()), path)
		o.ObserveInt64(limit, int64(threads.Cap()), path)
		return nil
	}, active, peak, limit)
	if err != nil {
		otel.Handle(fmt.Errorf("nxsugar: %w", err))
		return func() {}
	}
	return func() { _ = reg.Unregister() }
}

// extractTraceparent reads params["@metadata"]["traceparent"] and returns a
// context that carries the remote parent span, enabling end-to-end trace
// correlation from the task pusher to this worker.
//
// If no traceparent is present the returned context is context.Background().
func extractTraceparent(params interface{}) context.Context {
	tp := ei.N(params).M("@metadata").M("traceparent").StringZ()
	if tp == "" {
		return context.Background()
	}
	carrier := propagation.MapCarrier{"traceparent": tp}
	return otel.GetTextMapPropagator().Extract(context.Background(), carrier)
}

// fullMethod joins the path and the method of a task: "test.fibonacci" and
// "fib" give "test.fibonacci.fib". The paths of the Nexus task table end with a
// dot and the configured ones may not.
func fullMethod(path, method string) string {
	path = strings.TrimSuffix(path, ".")
	if path == "" {
		return method
	}
	return path + "." + method
}

func (t *Task) fullMethod() string { return fullMethod(t.Path, t.Method) }
