package nxsugar

// Framework log-event vocabulary and emission helper.
//
// Every line the framework emits on its own behalf carries event.name from
// this table plus a static message; failures carry the flat error group
// (error.type + exception.message). The two-nature
// model applies: task.serve is a work unit (Tipo A — outcome-blind name, the
// outcome travels in level + error.type); everything else is a point-in-time
// fact (Tipo B — one name per fact, _failed marks failure facts).
//
// Transition: emission sites keep their legacy `type` field (upstream wire
// value, verbatim) alongside event.name during the fleet's deprecation
// window. A future release removes `type` once dashboards and consumers have
// moved to event.name.
//
// The names are literals. From observability-go, this package only uses
// logging.Outcome, so that the code called by a task can tell its final line how
// it went without knowing that it is a task.
//
// The legacy public API (Log/LogWithFields/LogWithFieldsCtx) is kept
// unchanged for host applications: it predates event.name and remains the
// escape hatch for services that have not adopted the vocabulary yet.

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"sort"
	"strings"
)

// urlProblem is what is wrong with a URL, without the URL: it may carry a
// password.
func urlProblem(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err.Error()
	}
	return err.Error()
}

// Event names (event.name wire values) emitted by the framework.
const (
	// task.* — lifecycle of a served task.
	EventTaskServe               = "task.serve" // Tipo A: one line per task, INFO ok / WARN incomplete or rejected / ERROR failed
	EventTaskPulled              = "task.pulled"
	EventTaskTimeExceeded        = "task.time_exceeded"
	EventTaskException           = "task.exception"
	EventTaskOutputSchemaInvalid = "task.output_schema_invalid"

	// nexus.* — transport and serving-loop health.
	EventNexusPullFailed          = "nexus.pull_failed"
	EventNexusResultSendFailed    = "nexus.result_send_failed"
	EventNexusErrorSendFailed     = "nexus.error_send_failed"
	EventNexusReplyAcceptFailed   = "nexus.reply_accept_failed"
	EventNexusConnectionFailed    = "nexus.connection_failed"
	EventNexusConnectionEnded     = "nexus.connection_ended"
	EventNexusLoginFailed         = "nexus.login_failed"
	EventNexusVersionIncompatible = "nexus.version_incompatible"
	EventNexusServingStarted      = "nexus.serving_started"
	EventNexusServingStats        = "nexus.serving_stats"
	EventNexusStopRequested       = "nexus.stop_requested"
	EventNexusStopCompleted       = "nexus.stop_completed"
	EventNexusGracefulRequested   = "nexus.graceful_requested"
	EventNexusGracefulCompleted   = "nexus.graceful_completed"
	EventNexusGracefulTimeout     = "nexus.graceful_timeout"

	// config.* — boot-time configuration problems.
	EventConfigInvalid      = "config.invalid"
	EventConfigMissingParam = "config.missing_param"
	EventConfigInvalidURL   = "config.invalid_url"
	EventConfigNoServices   = "config.no_services"
	EventConfigNoMethods    = "config.no_methods"

	// schema.* — schema registration problems at boot.
	EventSchemaSharedFileFailed = "schema.shared_file_failed"
	EventSchemaSharedAddFailed  = "schema.shared_add_failed"
	EventSchemaMethodAddFailed  = "schema.method_add_failed"
)

// Error classes (error.type) used on framework lines: the same words as
// observability-go/logging and nxgo/nxotel.
const (
	errClassInvalidInput = "invalid_input"
	errClassConnection   = "connection"
	errClassUnauthorized = "unauthorized"
	errClassInternal     = "internal"
	errClassConflict     = "conflict"
	errClassTimeout      = "timeout"
)

// logEvent emits a framework event:
//
//   - event.name and path identify the line (path is the framework's routing
//     identity; host-app lines carry service.name from the injected logger);
//   - msg says what happened; errMsg, the reason, is added to it so that the
//     line is understood on its own;
//   - a non-empty errMsg renders the flat error group: error.type (the given
//     class, falling back to "internal" at ERROR level when unset, no class
//     below ERROR) + exception.message.
//
// fields are emitted sorted, like LogWithFieldsCtx.
func logEvent(ctx context.Context, level, path, event, msg, errMsg, class string, fields map[string]interface{}) {
	if ctx == nil {
		ctx = context.Background()
	}
	lvl := levelFromString(level)

	attrs := make([]slog.Attr, 0, 7+len(fields))
	attrs = append(attrs, slog.String("event.name", event), slog.String("path", path))
	if len(fields) > 0 {
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			attrs = append(attrs, slog.Any(k, fields[k]))
		}
	}
	if errMsg != "" {
		if class == "" {
			if lvl >= slog.LevelError {
				class = errClassInternal
			}
		}
		if class != "" {
			attrs = append(attrs, slog.String("error.type", class))
		}
		attrs = append(attrs, slog.String("exception.message", errMsg))
		if !strings.Contains(msg, errMsg) {
			msg += ": " + errMsg
		}
	}
	getLogger().LogAttrs(ctx, lvl, msg, attrs...)
}
