package nxsugar

import (
	"context"
	"net"
	"sync/atomic"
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
				var points []metricdata.DataPoint[int64]
				switch data := m.Data.(type) {
				case metricdata.Sum[int64]:
					points = data.DataPoints
				case metricdata.Gauge[int64]:
					points = data.DataPoints
				}
				for _, dp := range points {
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

	// Tasks that start and end between two reads are in the peak, once.
	read()
	if _, err := client.TaskPush("test.slow", nil, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); atomic.LoadUint64(&s.stats.TasksRunning) > 0 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	if got := read(); got["nxsugar.tasks.active"] != 0 || got["nxsugar.tasks.peak"] != 1 {
		t.Errorf("after a short task: %v, want 0 active and a peak of 1", got)
	}
	if got := read(); got["nxsugar.tasks.peak"] != 0 {
		t.Errorf("without tasks: %v, want a peak of 0", got)
	}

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

// TestPeakKeepsRunningTasks: a task that is still running counts in each report.
func TestPeakKeepsRunningTasks(t *testing.T) {
	st := &Stats{}
	first, second := st.taskStarted(), st.taskStarted()
	first()
	for i, want := range []uint64{2, 1, 1} {
		if got := st.takePeak(); got != want {
			t.Errorf("report %d: peak = %d, want %d", i, got, want)
		}
	}
	second()
	if got := st.takePeak(); got != 1 {
		t.Errorf("peak = %d, want 1: it ran after the previous report", got)
	}
	if got := st.takePeak(); got != 0 {
		t.Errorf("peak = %d, want 0", got)
	}
}
