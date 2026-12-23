package nxsugar

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/nayarsystems/nxgo/nxcore"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// TestCapacityMetrics: a service reports how many tasks it is running and how
// many it can run. Pulls waiting for work are not load.
func TestCapacityMetrics(t *testing.T) {
	previous := otel.GetMeterProvider()
	defer otel.SetMeterProvider(previous)
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	read := func() map[string]int64 {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		out := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					continue
				}
				for _, dp := range sum.DataPoints {
					if p, _ := dp.Attributes.Value("nexus.path"); p.AsString() != "test" {
						t.Errorf("%s: nexus.path = %q", m.Name, p.AsString())
					}
					out[m.Name] = dp.Value
				}
			}
		}
		return out
	}
	waitFor := func(active int64) {
		t.Helper()
		var got map[string]int64
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if got = read(); got["nxsugar.tasks.limit"] == 3 && got["nxsugar.tasks.active"] == active {
				return
			}
		}
		t.Fatalf("got %v, want %d active of 3", got, active)
	}

	addr, _ := startNexus(t)
	s := NewService("tcp://"+addr, "test", &ServiceOpts{Pulls: 2, MaxThreads: 3, PullTimeout: 30 * time.Millisecond})
	s.SetUser("u")
	s.SetPass("p")
	release := make(chan struct{})
	s.AddMethod("slow", func(*Task) (interface{}, *JsonRpcErr) { <-release; return nil, nil })
	done := make(chan error, 1)
	go func() { done <- s.Serve() }()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	client := nxcore.NewNexusConn(conn)
	defer client.Close()

	waitFor(0)
	for range 2 {
		client.TaskPushCh("test.slow", nil, 5*time.Second)
	}
	waitFor(2)
	close(release)
	waitFor(0)

	s.Stop()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the service did not stop")
	}
	if got := read(); len(got) != 0 {
		t.Errorf("a stopped service still reports %v", got)
	}
}
