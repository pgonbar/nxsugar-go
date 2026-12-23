package nxsugar

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nayarsystems/nxgo/nxcore"
	"go.opentelemetry.io/otel/trace"
)

func quiet(t *testing.T) {
	t.Helper()
	old, custom := logger, customLogger
	SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() {
		loggerMu.Lock()
		logger, customLogger = old, custom
		loggerMu.Unlock()
	})
}

func nexusClient(t *testing.T, addr string) *nxcore.NexusConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	nc := nxcore.NewNexusConn(conn)
	t.Cleanup(nc.Close)
	return nc
}

func sigterm(t *testing.T) {
	t.Helper()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
}

func wait(t *testing.T, what string, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout: %s", what)
		return nil
	}
}

// A deploy sends SIGTERM. The running task must finish and answer, even if
// another service of the same server is idle, and the task that arrives late
// must go back to the queue.
func TestServerSIGTERMLosesNoTask(t *testing.T) {
	quiet(t)
	addr, nexus := startNexus(t)
	started, finish := make(chan struct{}), make(chan struct{})

	s := NewServer("tcp://" + addr)
	s.SetUser("u")
	s.SetPass("p")
	s.AddService("idle", "idle", nil).AddMethod("x", func(*Task) (interface{}, *JsonRpcErr) { return nil, nil })
	s.AddService("busy", "busy", nil).AddMethod("slow", func(task *Task) (interface{}, *JsonRpcErr) {
		close(started)
		<-finish
		if s.services["idle"].GetConn() == nil {
			return nil, &JsonRpcErr{Cod: ErrInternal, Mess: "the connection of the other service is gone"}
		}
		return "done", nil
	})
	served := make(chan error, 1)
	go func() { served <- s.Serve() }()

	client := nexusClient(t, addr)
	answer := make(chan error, 1)
	go func() {
		res, err := client.TaskPush("busy.slow", nil, 0)
		if err == nil && res != "done" {
			t.Errorf("result: %v", res)
		}
		answer <- err
	}()
	<-started
	time.Sleep(50 * time.Millisecond) // the next pull is waiting by now
	sigterm(t)
	for !s.services["busy"].isStopping() || !s.services["idle"].isStopping() {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // time for "idle" to end

	go func() { _, _ = client.TaskPush("busy.slow", nil, 0) }()
	deadline := time.Now().Add(5 * time.Second)
	for nexus.waiting("busy") == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	nexus.mu.Lock()
	rejected := nexus.rejected
	nexus.mu.Unlock()
	if rejected != 1 {
		t.Errorf("late task: rejected %d times, want 1", rejected)
	}

	close(finish)
	if err := wait(t, "answer of the running task", answer); err != nil {
		t.Errorf("the running task was cut: %v", err)
	}
	if err := wait(t, "Serve", served); err != nil {
		t.Errorf("Serve: %v", err)
	}
}

func TestServiceSIGTERM(t *testing.T) {
	quiet(t)
	addr, _ := startNexus(t)
	started, finish := make(chan struct{}), make(chan struct{})
	s := NewService("tcp://u:p@"+addr, "one", nil)
	s.SetStatsPeriod(-1) // no stats: it used to crash
	s.AddMethod("slow", func(*Task) (interface{}, *JsonRpcErr) {
		close(started)
		<-finish
		return "done", nil
	})
	served := make(chan error, 1)
	go func() { served <- s.Serve() }()
	client := nexusClient(t, addr)
	answer := make(chan error, 1)
	go func() { _, err := client.TaskPush("one.slow", nil, 0); answer <- err }()
	<-started
	sigterm(t)
	time.Sleep(50 * time.Millisecond)
	close(finish)
	if err := wait(t, "answer", answer); err != nil {
		t.Errorf("the running task was cut: %v", err)
	}
	if err := wait(t, "Serve", served); err != nil {
		t.Errorf("Serve: %v", err)
	}
}

func TestServerStops(t *testing.T) {
	cases := []struct {
		name    string
		stop    func(s *Server, n *fakeNexus)
		wantErr string
	}{
		{"hard stop", func(s *Server, _ *fakeNexus) { s.Stop() }, ""},
		{"task does not end in time", func(s *Server, _ *fakeNexus) { s.GracefulStop() }, "graceful: timeout"},
		{"connection lost", func(_ *Server, n *fakeNexus) {
			n.mu.Lock()
			defer n.mu.Unlock()
			_ = n.service.Close()
		}, "connection ended"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			quiet(t)
			addr, nexus := startNexus(t)
			started, finish := make(chan struct{}), make(chan struct{})
			s := NewServer("tcp://u:p@" + addr)
			defer func() { // the task outlives Serve: do not leave it to the next test
				close(finish)
				s.services["a"].wg.Wait()
			}()
			s.SetGracefulExit(time.Second)
			s.AddService("a", "a", nil).AddMethod("slow", func(*Task) (interface{}, *JsonRpcErr) {
				close(started)
				<-finish
				return nil, nil
			})
			served := make(chan error, 1)
			go func() { served <- s.Serve() }()
			client := nexusClient(t, addr)
			go func() { _, _ = client.TaskPush("a.slow", nil, 0) }()
			<-started
			tc.stop(s, nexus)
			err := wait(t, "Serve", served)
			if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("Serve: got %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestGetLogLevel(t *testing.T) {
	quiet(t)
	loggerMu.Lock()
	customLogger = false
	loggerMu.Unlock()
	for _, level := range []string{DebugLevel, InfoLevel, WarnLevel, ErrorLevel, PanicLevel} {
		s := &Service{}
		s.SetLogLevel(level)
		if got := GetLogLevel(); got != level || s.LogLevel != level || s.debugEnabled != (level == DebugLevel) {
			t.Errorf("%s: GetLogLevel=%s LogLevel=%s debug=%v", level, got, s.LogLevel, s.debugEnabled)
		}
	}
}

// spanHandler records the trace of the context, as an OTLP handler does.
type spanHandler struct {
	slog.Handler
	traceID *string
}

func (h spanHandler) Handle(ctx context.Context, r slog.Record) error {
	*h.traceID = trace.SpanContextFromContext(ctx).TraceID().String()
	return h.Handler.Handle(ctx, r)
}

func TestTaskLog(t *testing.T) {
	quiet(t)
	var buf bytes.Buffer
	var traceID string
	SetLogger(slog.New(spanHandler{slog.NewJSONHandler(&buf, nil), &traceID}))

	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	task := &Task{Task: nxcore.Task{Id: "t1", Path: "a.", Method: "b"}, Service: &Service{Name: "svc", Path: "a"}}
	task.Ctx = trace.ContextWithSpanContext(context.Background(), sc)
	fields := map[string]interface{}{"sms.provider": "x"}
	task.LogWithFields(WarnLevel, fields, "retry %d", 2)

	var line map[string]interface{}
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"level": "WARN", "msg": "retry 2", "task_id": "t1", "rpc.method": "a.b", "sms.provider": "x"} {
		if line[k] != want {
			t.Errorf("%s: got %v, want %q", k, line[k], want)
		}
	}
	if traceID != sc.TraceID().String() {
		t.Errorf("not linked to the trace of the task: %s", traceID)
	}
	if len(fields) != 1 {
		t.Error("the fields of the caller were modified")
	}

	(&Task{}).Log(InfoLevel, "a task built by a test must not crash")
}
