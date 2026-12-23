package nxsugar

import (
	"context"
	"strings"

	"github.com/jaracil/ei"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/nayarsystems/nxgo/nxotel"
)

var rpcOtel = nxotel.New("github.com/nayarsystems/nxsugar-go", nxotel.Server)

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
