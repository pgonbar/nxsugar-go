package nxsugar

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nayarsystems/nxgo/nxcore"
	"github.com/nayarsystems/nxgo/nxotel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// fakeNexus is a Nexus server with one path, "test.": pushed tasks go to
// whoever pulls, and results go back to whoever pushed.
type fakeNexus struct {
	tasks chan map[string]interface{}
	mu    sync.Mutex
	reply map[string]func(result, err interface{})
}

func startNexus(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	b := &fakeNexus{tasks: make(chan map[string]interface{}, 10), reply: map[string]func(a, b interface{}){}}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	return l.Addr().String()
}

func (b *fakeNexus) serve(c net.Conn) {
	var wmu sync.Mutex
	dec, enc := json.NewDecoder(c), json.NewEncoder(c)
	for {
		var req struct {
			Id     uint64
			Method string
			Params map[string]interface{}
		}
		if dec.Decode(&req) != nil {
			return
		}
		reply := func(result, err interface{}) {
			m := map[string]interface{}{"jsonrpc": "2.0", "id": req.Id, "result": result}
			if err != nil {
				m["error"] = err
			}
			wmu.Lock()
			defer wmu.Unlock()
			_ = enc.Encode(m)
		}
		switch req.Method {
		case "sys.version":
			reply(map[string]interface{}{"version": "1.8.0"}, nil)
		case "sys.login":
			reply(map[string]interface{}{"connid": "c1"}, nil)
		case "task.push":
			b.mu.Lock()
			id := fmt.Sprint("t", len(b.reply))
			b.reply[id] = reply
			b.mu.Unlock()
			method := req.Params["method"].(string)
			b.tasks <- map[string]interface{}{"taskid": id, "path": "test.", "method": strings.TrimPrefix(method, "test."), "params": req.Params["params"]}
		case "task.pull":
			go func() {
				select {
				case task := <-b.tasks:
					reply(task, nil)
				case <-time.After(30 * time.Millisecond):
					reply(nil, map[string]interface{}{"code": ErrTimeout, "message": "Timeout"})
				}
			}()
		case "task.result", "task.error":
			b.mu.Lock()
			answer := b.reply[req.Params["taskid"].(string)]
			b.mu.Unlock()
			if req.Method == "task.result" {
				answer(req.Params["result"], nil)
			} else {
				answer(nil, map[string]interface{}{"code": req.Params["code"], "message": req.Params["message"]})
			}
			reply(true, nil)
		default:
			reply(nil, nil)
		}
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// served returns the task.serve lines.
func (s *syncBuffer) served(t *testing.T) []map[string]interface{} {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]interface{}
	for _, line := range strings.Split(strings.TrimSpace(s.b.String()), "\n") {
		var m map[string]interface{}
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("%v: %s", err, line)
		}
		if m["event.name"] == EventTaskServe {
			out = append(out, m)
		}
	}
	return out
}

func attrMap(kvs []attribute.KeyValue) map[string]string {
	m := map[string]string{}
	for _, kv := range kvs {
		m[string(kv.Key)] = kv.Value.AsString()
	}
	return m
}

// TestTaskTelemetry checks the promise of serveTask: every task, whatever
// happens to it, leaves one server span, one measure and one task.serve line,
// and the three say the same.
func TestTaskTelemetry(t *testing.T) {
	logs := &syncBuffer{}
	spans := tracetest.NewInMemoryExporter()
	reader := sdkmetric.NewManualReader()
	SetLogger(slog.New(slog.NewJSONHandler(logs, nil)))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	// It keeps the first MeterProvider that it sees: renew it for -count.
	rpcOtel = nxotel.New("test", nxotel.Server)

	addr := startNexus(t)
	s := NewService("tcp://"+addr, "test", &ServiceOpts{Pulls: 1, MaxThreads: 2, PullTimeout: time.Second})
	s.SetUser("u")
	s.SetPass("p")
	s.SetStatsPeriod(time.Minute)
	var seenPath string
	s.AddMethod("ok", func(task *Task) (interface{}, *JsonRpcErr) {
		seenPath = task.Path + task.Method
		return "ok", nil
	})
	s.AddMethod("fail", func(*Task) (interface{}, *JsonRpcErr) {
		return nil, &JsonRpcErr{Cod: ErrPermissionDenied, Mess: "no"}
	})
	s.AddMethod("refined", func(task *Task) (interface{}, *JsonRpcErr) {
		task.LogFields(map[string]interface{}{"error.type": "conflict"})
		return nil, &JsonRpcErr{Cod: 42, Mess: "already there"}
	})
	s.AddMethod("panic", func(*Task) (interface{}, *JsonRpcErr) { panic("boom") })
	if err := s.AddMethodSchema("strict", &Schema{Input: `{"type":"object","required":["id"]}`},
		func(*Task) (interface{}, *JsonRpcErr) { return "ok", nil }); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve() }()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	client := nxcore.NewNexusConn(conn)
	defer client.Close()
	time.Sleep(100 * time.Millisecond) // some empty pulls: they must leave nothing

	cases := []struct {
		method     string
		spanMethod string // rpc.method in span and metric
		errorType  string
		status     string
	}{
		{"ok", "test.ok", "", ""},
		{"fail", "test.fail", "unauthorized", "-32010"},
		{"refined", "test.refined", "conflict", "42"},
		{"panic", "test.panic", "internal", "-32603"},
		{"strict", "test.strict", "invalid_input", "-32602"},
		{"missing", "_OTHER", "not_found", "-32601"},
	}
	for _, tc := range cases {
		_, err := client.TaskPushCtx(context.Background(), "test."+tc.method, map[string]interface{}{"a": 1}, 5*time.Second)
		if (err != nil) != (tc.errorType != "") {
			t.Errorf("%s: unexpected answer: %v", tc.method, err)
		}
		if err != nil && strings.Contains(err.Error(), "goroutine") {
			t.Errorf("%s: the caller received the stack", tc.method)
		}
	}
	// The answer arrives before the task is finished.
	deadline := time.Now().Add(5 * time.Second)
	for len(logs.served(t)) < len(cases) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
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

	if seenPath != "test.ok" {
		t.Errorf("handlers rely on Path+Method: got %q", seenPath)
	}

	lines := map[string]map[string]interface{}{}
	for _, l := range logs.served(t) {
		lines[l["rpc.method"].(string)] = l
	}
	if n := len(logs.served(t)); n != len(cases) {
		t.Errorf("got %d task.serve lines, want %d", n, len(cases))
	}

	byID := map[trace.SpanID]tracetest.SpanStub{}
	server := map[string]tracetest.SpanStub{}
	for _, sp := range spans.GetSpans() {
		byID[sp.SpanContext.SpanID()] = sp
		if sp.Name == "task.pull" {
			t.Error("an empty wait created a span")
		}
		if sp.SpanKind == trace.SpanKindServer {
			a := attrMap(sp.Attributes)
			server[a["rpc.method"]] = sp
		}
	}

	measures := map[string]map[string]string{}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.server.call.duration" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				a := attrMap(dp.Attributes.ToSlice())
				measures[a["rpc.method"]] = a
				if dp.Count != 1 {
					t.Errorf("%s: measured %d times", a["rpc.method"], dp.Count)
				}
			}
		}
	}

	for _, tc := range cases {
		line, sp, meas := lines["test."+tc.method], server[tc.spanMethod], measures[tc.spanMethod]
		if line == nil || sp.Name == "" || meas == nil {
			t.Errorf("%s: missing signal: log=%v span=%v metric=%v", tc.method, line != nil, sp.Name != "", meas != nil)
			continue
		}
		wantLevel, wantStatus := "INFO", codes.Unset
		if tc.errorType != "" {
			wantLevel, wantStatus = "ERROR", codes.Error
		}
		if line["level"] != wantLevel || sp.Status.Code != wantStatus {
			t.Errorf("%s: level=%v status=%v", tc.method, line["level"], sp.Status.Code)
		}
		a := attrMap(sp.Attributes)
		logType, _ := line["error.type"].(string)
		logStatus, _ := line["rpc.status_code"].(string)
		for signal, got := range map[string][2]string{
			"log":    {logType, logStatus},
			"span":   {a["error.type"], a["rpc.status_code"]},
			"metric": {meas["error.type"], meas["rpc.status_code"]},
		} {
			if want := [2]string{tc.errorType, tc.status}; got != want {
				t.Errorf("%s: %s says %v, want %v", tc.method, signal, got, want)
			}
		}
		if took := sp.EndTime.Sub(sp.StartTime).Seconds(); line["duration_s"] != took {
			t.Errorf("%s: the log says %v s and the span %v s", tc.method, line["duration_s"], took)
		}
		parent := byID[sp.Parent.SpanID()]
		if parent.SpanKind != trace.SpanKindClient || parent.Name != "test."+tc.method {
			t.Errorf("%s: the parent is %q, want its push", tc.method, parent.Name)
		}
	}
}
