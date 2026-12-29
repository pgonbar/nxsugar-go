package nxsugar

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xeipuuv/gojsonschema"

	"github.com/jaracil/ei"
	nxcli "github.com/nayarsystems/nxgo"
	nexus "github.com/nayarsystems/nxgo/nxcore"
	"github.com/nayarsystems/nxgo/nxotel"
	"github.com/nayarsystems/observability-go/logging"
	"go.opentelemetry.io/otel/attribute"
)

/*
Service pulls tasks from a nexus path and resolves them.
A `Service` can be created with a call to `NewService()` or `NewServiceFromConfig()`. It can also be created by adding it to a `Server` or `ServerFromConfig` with a call to `AddService()`.
Its configuration can be changed with calls to `Set...()`.
Multiple methods or a handler can be added to it with calls to `AddMethod()` or `SetHandler()`.
Once it is configured and its methods added, a call to `Serve()` will start the service.
*/
type Service struct {
	Name          string
	Description   string
	Url           string
	User          string
	Pass          string
	Path          string
	Pulls         int
	PullTimeout   time.Duration
	MaxThreads    int
	StatsPeriod   time.Duration
	GracefulExit  time.Duration
	LogLevel      string
	Version       string
	Testing       bool
	ConnState     func(*NexusConn, NexusConnState)
	nc            *nexus.NexusConn
	methods       map[string]*method
	handler       *method
	sharedSchemas map[string]gojsonschema.JSONLoader
	stats         *Stats
	stopServeCh   chan (bool)
	threadsSem    *semaphore
	wg            *sync.WaitGroup
	stopping      bool
	stopLock      *sync.Mutex
	debugEnabled  bool
	sharedConn    bool
	connId        string
	connLock      sync.Mutex
}

type NexusConnState int

func (cs NexusConnState) String() string {
	return connStateStr[cs]
}

const (
	StateInitializing NexusConnState = iota
	StateConnecting
	StateLoggingIn
	StateServing
	StateStopped
)

var connStateStr = map[NexusConnState]string{
	StateInitializing: "initializing",
	StateConnecting:   "connecting",
	StateLoggingIn:    "logging in",
	StateServing:      "serving",
	StateStopped:      "stopped",
}

type method struct {
	disablePullLog          bool
	enableResponseResultLog bool
	enableResponseErrorLog  bool
	logOnTimeExceeded       time.Duration
	redactParams            []string
	paramsMaxLen            int
	paramsInLogs            bool
	inSchema                *methodSchema
	resSchema               *methodSchema
	errSchema               *methodSchema
	pacts                   []*methodPact
	computedSchema          interface{}
	f                       func(t *Task)
	testf                   func(t *Task)
}

type MethodOpts struct {
	TestFunction            func(*Task) (interface{}, *JsonRpcErr)
	DisablePullLog          bool
	EnableResponseResultLog bool
	EnableResponseErrorLog  bool
	LogOnTimeExceeded       time.Duration
	RedactParams            []string
	ParamsMaxLen            int
	// ParamsInLogs includes the (sanitized) task params in framework logs.
	// Off by default: payloads belong to traces, not logs.
	ParamsInLogs bool
}

// sanitizeParams applies the per-method logging policy to a value (task params
// or result): keys listed in redactParams are replaced by a marker keeping the
// original size, and every string longer than paramsMaxLen (when > 0) is
// truncated to that length plus "...". The original structure is preserved so
// log lines stay valid JSON.
func sanitizeParams(v interface{}, redactParams []string, paramsMaxLen int) interface{} {
	if v == nil {
		return nil
	}
	redact := make(map[string]bool, len(redactParams))
	for _, k := range redactParams {
		redact[k] = true
	}
	return sanitizeValue(v, redact, paramsMaxLen, 0)
}

func sanitizeValue(v interface{}, redact map[string]bool, maxLen, depth int) interface{} {
	// Guard against pathological nesting (e.g. self-referencing structures).
	if depth > 32 {
		return v
	}
	switch t := v.(type) {
	case map[string]interface{}:
		out := make(map[string]interface{}, len(t))
		for k, val := range t {
			if redact[k] {
				out[k] = fmt.Sprintf("[redacted len=%d]", valueLen(val))
				continue
			}
			out[k] = sanitizeValue(val, redact, maxLen, depth+1)
		}
		return out
	case []interface{}:
		out := make([]interface{}, len(t))
		for i, val := range t {
			out[i] = sanitizeValue(val, redact, maxLen, depth+1)
		}
		return out
	case string:
		if maxLen > 0 && len(t) > maxLen {
			return t[:maxLen] + "..."
		}
		return t
	default:
		return v
	}
}

// valueLen returns the size of a value in bytes, used by the redaction marker.
func valueLen(v interface{}) int {
	if s, ok := v.(string); ok {
		return len(s)
	}
	if b, err := json.Marshal(v); err == nil {
		return len(b)
	}
	return 0
}

const (
	defaultLogParamsMaxLen = 256
)

// sanitizeAndView applies the per-method logging policy to a value (task params
// or result): keys listed in redactParams are replaced by a marker keeping the
// original size, and every string longer than paramsMaxLen (when > 0) is
// truncated to that length plus "...". The original structure is preserved so
// log lines stay valid JSON.
func sanitizeAndView(v interface{}, redactParams []string, paramsMaxLen int) interface{} {
	if paramsMaxLen == 0 {
		paramsMaxLen = defaultLogParamsMaxLen
	}
	return sanitizeParams(v, redactParams, paramsMaxLen)
}

/*
Stats holds the statistics of a service.
*/
type Stats struct {
	TaskPullsDone       uint64 `json:"task-pulls-done"`
	TaskPullTimeouts    uint64 `json:"task-pull-timeouts"`
	TasksPulled         uint64 `json:"tasks-pulled"`
	TasksPanic          uint64 `json:"tasks-panic"`
	TasksServed         uint64 `json:"tasks-served"`
	TasksMethodNotFound uint64 `json:"tasks-method-not-found"`
	TasksRunning        uint64 `json:"tasks-running"`

	tasksPeak uint64 // most tasks at once since the last takePeak
}

// taskStarted counts a task as running until the returned function is called.
func (st *Stats) taskStarted() (ended func()) {
	st.raisePeak(atomic.AddUint64(&st.TasksRunning, 1))
	return func() { atomic.AddUint64(&st.TasksRunning, ^uint64(0)) }
}

func (st *Stats) raisePeak(running uint64) {
	for {
		peak := atomic.LoadUint64(&st.tasksPeak)
		if running <= peak || atomic.CompareAndSwapUint64(&st.tasksPeak, peak, running) {
			return
		}
	}
}

// takePeak returns the most tasks that ran at once since the previous call. The
// tasks that are still running count for the next one too.
func (st *Stats) takePeak() uint64 {
	peak := atomic.SwapUint64(&st.tasksPeak, 0)
	running := atomic.LoadUint64(&st.TasksRunning)
	st.raisePeak(running)
	return max(peak, running)
}

/*
ServiceOpts is the configuration for creating a service.
*/
type ServiceOpts struct {
	Pulls       int
	PullTimeout time.Duration
	MaxThreads  int
	Testing     bool
}

/*
NewService creates a new nexus service
If passed ServiceOpts is nil the defaults are 1 pull, an hour of pullTimeout and runtime.NumCPU() maxThreads.
Debug output is disabled by deafult
StatsPeriod defaults to 5 minutes
GracefulExitTime defaults to 20 seconds
*/
func NewService(url string, path string, opts *ServiceOpts) *Service {
	parseFlags()
	url, username, password := parseServerUrl(url)
	opts = populateOpts(opts)
	return &Service{Name: "service", Url: url, User: username, Pass: password, Path: path, Pulls: opts.Pulls, PullTimeout: opts.PullTimeout, MaxThreads: opts.MaxThreads, LogLevel: "info", StatsPeriod: time.Minute * 5, GracefulExit: time.Second * 20, Testing: opts.Testing, Version: "0.0.0"}
}

// Set defaults for Opts
func populateOpts(opts *ServiceOpts) *ServiceOpts {
	if opts == nil {
		opts = &ServiceOpts{
			Pulls:       1,
			PullTimeout: time.Hour,
			MaxThreads:  runtime.NumCPU(),
		}
	}
	if opts.Pulls <= 0 {
		opts.Pulls = 1
	}
	if opts.PullTimeout < 0 {
		opts.PullTimeout = 0
	}
	if opts.MaxThreads <= 0 {
		opts.MaxThreads = 1
	}
	if opts.MaxThreads < opts.Pulls {
		opts.MaxThreads = opts.Pulls
	}
	return opts
}

// Get url, user and pass
func parseServerUrl(server string) (string, string, string) {
	var username string
	var password string
	if !strings.Contains(server, "://") {
		server = "tcp://" + server
	}
	parsed, err := url.Parse(server)
	if err == nil && parsed.User != nil {
		username = parsed.User.Username()
		password, _ = parsed.User.Password()
	}
	return server, username, password
}

// GetConn returns the underlying nexus connection of a service
func (s *Service) GetConn() *NexusConn {
	s.connLock.Lock()
	defer s.connLock.Unlock()
	if s.nc == nil {
		return nil
	}
	return &NexusConn{NexusConn: s.nc}
}

func (s *Service) getConnid() string {
	s.connLock.Lock()
	defer s.connLock.Unlock()
	return s.connId
}

func (s *Service) setConn(nc *nexus.NexusConn) {
	s.connLock.Lock()
	defer s.connLock.Unlock()
	s.nc = nc
	if nc != nil {
		s.sharedConn = true
		s.connId = s.nc.Id()
	} else {
		s.sharedConn = false
		s.connId = ""
	}
}

func (s *Service) addMethod(name string, schema *Schema, f func(*Task) (interface{}, *JsonRpcErr), opts *MethodOpts) error {
	if s.methods == nil {
		s.initMethods()
	}
	s.methods[name] = &method{disablePullLog: opts.DisablePullLog, enableResponseResultLog: opts.EnableResponseResultLog, enableResponseErrorLog: opts.EnableResponseErrorLog, logOnTimeExceeded: opts.LogOnTimeExceeded, redactParams: opts.RedactParams, paramsMaxLen: opts.ParamsMaxLen, paramsInLogs: opts.ParamsInLogs, f: defMethodWrapper(f), testf: nil, inSchema: nil, resSchema: nil, errSchema: nil, pacts: []*methodPact{}}
	if opts.TestFunction != nil {
		s.methods[name].testf = defMethodWrapper(opts.TestFunction)
	}
	if schema != nil {
		err, errM := s.addSchemaToMethod(name, schema)
		if err != nil {
			errM["rpc.method"] = fullMethod(s.Path, name)
			logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventSchemaMethodAddFailed, "method schema could not be registered", err.Error(), errClassInvalidInput, errM)
			return err
		}
	}
	return nil
}

func (s *Service) initMethods() {
	s.methods = map[string]*method{}

	// Add @schema method
	s.methods["@schema"] = &method{
		f: func(t *Task) {
			methodSchemas := map[string]interface{}{}
			for name, m := range s.methods {
				methodSchemas[name] = m.computedSchema
			}

			sendRes := ei.M{
				"methods": methodSchemas,
			}

			if ei.N(t.Params).M("include_shared").BoolZ() {
				sharedSchemas := map[string]interface{}{}
				for name, s := range s.sharedSchemas {
					sharedSchemas[name] = s.JsonSource()
				}
				sendRes["shared"] = sharedSchemas
			}

			_, err := t.SendResultCtx(t.Ctx, sendRes)
			if err != nil {
				logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventNexusResultSendFailed, "could not send result to caller", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_result", "rpc.method": t.fullMethod()})
				t.SendErrorCtx(t.Ctx, ErrInternal, "could not send result", nil)
			}
		},
		computedSchema: map[string]interface{}{},
	}

	// Add @info method
	s.methods["@info"] = &method{
		f: func(t *Task) {
			_, err := t.SendResultCtx(t.Ctx, ei.M{
				"name":          s.Name,
				"description":   s.Description,
				"version":       s.Version,
				"nxcli-version": Info.NxcliVersion,
				"wan-ip":        Info.WanIp,
				"lan-ips":       Info.LanIps,
				"user":          Info.User,
				"directory":     Info.Dir,
				"uptime":        int(time.Since(Info.Started).Seconds()),
				"testing":       s.IsTesting(),
				"stats":         *s.stats,
			})
			if err != nil {
				logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventNexusResultSendFailed, "could not send result to caller", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_result", "rpc.method": t.fullMethod()})
				t.SendErrorCtx(t.Ctx, ErrInternal, "could not send result", nil)
			}
		},
		computedSchema: map[string]interface{}{},
	}

	// Add @ping method
	s.methods["@ping"] = &method{
		f: func(t *Task) {
			_, err := t.SendResultCtx(t.Ctx, "pong")
			if err != nil {
				logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventNexusResultSendFailed, "could not send result to caller", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_result", "rpc.method": t.fullMethod()})
				t.SendErrorCtx(t.Ctx, ErrInternal, "could not send result", nil)
			}
		},
		computedSchema: map[string]interface{}{},
	}
}

func defMethodWrapper(f func(*Task) (interface{}, *JsonRpcErr)) func(*Task) {
	return func(t *Task) {
		res, err := f(t)
		if res != nil {
			t.Tags["@local-response-result"] = res
		}
		if err != nil {
			t.Tags["@local-response-error"] = err
		}
		if _, ok := t.Tags["@local-repliedTo"]; ok {
			return
		}
		if err != nil {
			_, serr := t.SendErrorCtx(t.Ctx, err.Cod, err.Mess, err.Dat)
			if serr != nil {
				logEvent(t.Ctx, ErrorLevel, t.Service.Name+"/"+t.Service.Path, EventNexusErrorSendFailed, "could not send error to caller", serr.Error(), nxotel.ErrorType(serr), ei.M{"type": "send_error", "rpc.method": t.fullMethod()})
			}
		} else {
			_, serr := t.SendResultCtx(t.Ctx, res)
			if serr != nil {
				logEvent(t.Ctx, ErrorLevel, t.Service.Name+"/"+t.Service.Path, EventNexusResultSendFailed, "could not send result to caller", serr.Error(), nxotel.ErrorType(serr), ei.M{"type": "send_result", "rpc.method": t.fullMethod()})
				t.SendErrorCtx(t.Ctx, ErrInternal, "could not send result", nil)
			}
		}
	}
}

/*
ReplyToWrapper is a wrapper for methods.
If a replyTo map parameter is set with a type parameter (with "pipe" or "service" values) and a path
parameter with the service path or pipeId to respond to, the usual SendError/SendResult pattern will
be skipped and the answer will go to the pipe or service specified after doing an Accept() to the task.
*/
func ReplyToWrapper(f func(*Task) (interface{}, *JsonRpcErr)) func(*Task) (interface{}, *JsonRpcErr) {
	return func(t *Task) (interface{}, *JsonRpcErr) {
		var repTy, repPath string
		var ok bool
		if replyTo, err := ei.N(t.Params).M("replyTo").MapStr(); err != nil {
			return f(t)
		} else {
			if repPath, ok = replyTo["path"].(string); !ok {
				return f(t)
			}
			if repTy, ok = replyTo["type"].(string); !ok || (repTy != "pipe" && repTy != "service") {
				return f(t)
			}
		}
		res, errm := f(t)
		t.Tags["@local-repliedTo"] = true
		_, err := t.Accept()
		if err != nil {
			logEvent(t.Ctx, WarnLevel, t.Service.Name+"/"+t.Service.Path, EventNexusReplyAcceptFailed, "could not accept task", err.Error(), nxotel.ErrorType(err), ei.M{"type": "reply_to_accept", "rpc.method": t.fullMethod()})
		} else if repTy == "pipe" {
			if pipe, err := t.GetConn().PipeOpen(repPath); err != nil {
				logEvent(t.Ctx, WarnLevel, t.Service.Name+"/"+t.Service.Path, EventNexusReplyAcceptFailed, "could not open reply pipe", err.Error(), nxotel.ErrorType(err), ei.M{"type": "reply_to_accept", "rpc.method": t.fullMethod(), "reply.path": repPath})
			} else if _, err = pipe.Write(map[string]interface{}{"result": res, "error": errm, "task": map[string]interface{}{"path": t.Path, "method": t.Method, "params": t.Params, "tags": t.Tags}}); err != nil {
				logEvent(t.Ctx, WarnLevel, t.Service.Name+"/"+t.Service.Path, EventNexusReplyAcceptFailed, "could not write response to reply pipe", err.Error(), nxotel.ErrorType(err), ei.M{"type": "reply_to_accept", "rpc.method": t.fullMethod(), "reply.path": repPath})
			}
		} else if repTy == "service" {
			if _, err := t.GetConn().TaskPush(repPath, map[string]interface{}{"result": res, "error": errm, "task": map[string]interface{}{"path": t.Path, "method": t.Method, "params": t.Params, "tags": t.Tags}}, time.Second*30, &nexus.TaskOpts{Detach: true}); err != nil {
				logEvent(t.Ctx, WarnLevel, t.Service.Name+"/"+t.Service.Path, EventNexusReplyAcceptFailed, "could not push response task to reply path", err.Error(), nxotel.ErrorType(err), ei.M{"type": "reply_to_accept", "rpc.method": t.fullMethod(), "reply.path": repPath})
			}
		}
		return res, errm
	}
}

/*
AddMethod adds (or replaces if already added) a method for the service.
If three arguments are provided, the third is a struct containing options for the method.
The function that receives the nexus.Task should return a result or an error.
*/
func (s *Service) AddMethod(name string, f func(*Task) (interface{}, *JsonRpcErr), opts ...*MethodOpts) {
	if len(opts) == 0 {
		opts = []*MethodOpts{&MethodOpts{}}
	}
	s.addMethod(name, nil, f, opts[0])
}

/*
SetHandler sets the task handler for all methods, to allow custom parsing of the method.
When a handler is set, methods added with AddMethod() have no effect.
Passing a nil will remove the handler and turn back to methods from AddMethod().
*/
func (s *Service) SetHandler(h func(*Task) (interface{}, *JsonRpcErr), opts ...*MethodOpts) {
	if h == nil {
		s.handler = nil
		return
	}
	if len(opts) == 0 {
		opts = []*MethodOpts{&MethodOpts{}}
	}
	opt := opts[0]
	s.handler = &method{disablePullLog: opt.DisablePullLog, enableResponseResultLog: opt.EnableResponseResultLog, enableResponseErrorLog: opt.EnableResponseErrorLog, logOnTimeExceeded: opt.LogOnTimeExceeded, redactParams: opt.RedactParams, paramsMaxLen: opt.ParamsMaxLen, paramsInLogs: opt.ParamsInLogs, f: defMethodWrapper(h)}
	if opt.TestFunction != nil {
		s.handler.testf = defMethodWrapper(opt.TestFunction)
	}
}

// SetDescription modifies the service description
func (s *Service) SetDescription(descr string) {
	s.Description = descr
}

// SetUrl modifies the service url
func (s *Service) SetUrl(url string) {
	s.Url = url
}

// SetUser modifies the service user
func (s *Service) SetUser(user string) {
	s.User = user
}

// SetPass modifies the service pass
func (s *Service) SetPass(pass string) {
	s.Pass = pass
}

// SetPrefix modifies the service path
func (s *Service) SetPath(path string) {
	s.Path = path
}

// SetPulls modifies the number of concurrent nexus task.pull calls
func (s *Service) SetPulls(pulls int) {
	s.Pulls = pulls
}

// SetMaxThreads modifies the number of maximum concurrent goroutines resolving nexus.Task
func (s *Service) SetMaxThreads(maxThreads int) {
	s.MaxThreads = maxThreads
}

// SetPullTimeout modifies the time to wait for a nexus.Task for each nexus.TaskPull call
func (s *Service) SetPullTimeout(t time.Duration) {
	s.PullTimeout = t
}

// SetLogLevel modifies the service log level (one of debug, info, warn, error, fatal, panic).
func (s *Service) SetLogLevel(t string) {
	t = strings.ToLower(t)
	SetLogLevel(t)
	// The effective one: a logger set with SetLogger keeps its own level.
	s.LogLevel = GetLogLevel()
	s.debugEnabled = s.LogLevel == DebugLevel
}

// SetStatsPeriod changes the period for the stats to be printed
func (s *Service) SetStatsPeriod(t time.Duration) {
	s.StatsPeriod = t
}

// SetGratefulExitTime sets the gracefull waiting time after a call to StopGraceful() is done
func (s *Service) SetGracefulExit(t time.Duration) {
	s.GracefulExit = t
}

// SetVersion sets the version of the service
func (s *Service) SetVersion(major int, minor int, patch int) {
	s.Version = fmt.Sprintf("%d.%d.%d", major, minor, patch)
}

// SetTesting turns on or off the service testing mode
func (s *Service) SetTesting(t bool) {
	s.Testing = t
}

// IsTesting returns whether the service is in testing mode
func (s *Service) IsTesting() bool {
	return s.Testing
}

// GetMethods returns a list of the methods the service has
// It returns nil if using a handler
func (s *Service) GetMethods() []string {
	if s.handler != nil {
		return nil
	}
	ms := []string{}
	for m, _ := range s.methods {
		ms = append(ms, m)
	}
	return ms
}

// GracefulStop stops pulling tasks, tries to finish working tasks and then cancels nexus connection (with a timeout)
func (s *Service) GracefulStop() {
	select {
	case s.stopServeCh <- true:
	default:
	}
}

// Stop cancels nexus connection, cancelling all tasks and stops serving
func (s *Service) Stop() {
	select {
	case s.stopServeCh <- false:
	default:
	}
}

func (s *Service) setState(state NexusConnState) {
	if hook := s.ConnState; hook != nil {
		hook(s.GetConn(), state)
	}
}

/*
Serve connects and authenticates with nexus, starts all the pulls and starts serving.
It returns any error with the service or the first error from one of its pulls.
A SIGINT or SIGTERM starts a graceful stop: no more tasks are accepted and the running ones have GracefulExit to finish. A second signal stops at once.
*/
func (s *Service) Serve() error {
	parseFlags()
	var err error

	defer s.setState(StateStopped)
	// With a shared connection the Server decides when to close it: other
	// services may still be finishing their tasks with it.
	shared := s.sharedConn
	if !shared {
		s.resetStop()
		defer s.setConn(nil)
	}
	s.setState(StateInitializing)

	// Set log level
	s.SetLogLevel(s.LogLevel)

	// Return an error if no methods where added
	if s.methods == nil && s.handler == nil {
		err = fmt.Errorf("no methods to serve")
		logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventConfigNoMethods, "no methods to serve", err.Error(), errClassInvalidInput, ei.M{"type": "no_methods"})
		return err
	}

	// Parse url
	if !s.sharedConn {
		_, err = url.Parse(s.Url)
		if err != nil {
			cause := urlProblem(err)
			err = fmt.Errorf("invalid nexus url (%s): %s", s.Url, err.Error())
			logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventConfigInvalidURL, "invalid nexus url", cause, errClassInvalidInput, ei.M{"type": "invalid_url", "url.full": s.Url})
			return err
		}
	}

	// Check service
	if s.MaxThreads < 0 {
		s.MaxThreads = 1
	}
	if s.Pulls < 0 {
		s.Pulls = 1
	}
	if s.MaxThreads < s.Pulls {
		s.MaxThreads = s.Pulls
	}
	if s.PullTimeout < 0 {
		s.PullTimeout = 0
	}
	if s.StatsPeriod < time.Millisecond*100 {
		if s.StatsPeriod < 0 {
			s.StatsPeriod = 0
		} else {
			s.StatsPeriod = time.Millisecond * 100
		}
	}
	if s.GracefulExit <= time.Second {
		s.GracefulExit = time.Second
	}
	if s.Version == "" {
		s.Version = "0.0.0"
	}

	if !s.sharedConn {
		s.setState(StateConnecting)
		// Dial
		s.connLock.Lock()
		s.nc, err = nxcli.Dial(s.Url, nxcli.NewDialOptions())
		s.connLock.Unlock()
		if err != nil {
			if err == nxcli.ErrVersionIncompatible {
				logEvent(context.Background(), WarnLevel, s.Name+"/"+s.Path, EventNexusVersionIncompatible, "incompatible nexus server version", "", "", ei.M{"type": "incompatible_version", "url.full": s.Url, "client_version": fmt.Sprint(nxcli.Version), "server_version": fmt.Sprint(s.nc.NexusVersion)})
			} else {
				cause := err.Error()
				err = fmt.Errorf("can't connect to nexus server (%s): %s", s.Url, err.Error())
				logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventNexusConnectionFailed, "connection to nexus failed", cause, errClassConnection, ei.M{"type": "connection_error", "url.full": s.Url})
				return err
			}
		}

		s.setState(StateLoggingIn)

		// Login
		s.connLock.Lock()
		_, err = s.nc.Login(s.User, s.Pass)
		s.connLock.Unlock()
		if err != nil {
			cause := err.Error()
			err = fmt.Errorf("can't login to nexus server (%s) as (%s): %s", s.Url, s.User, err.Error())
			logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventNexusLoginFailed, "nexus login failed", cause, errClassUnauthorized, ei.M{"type": "login_error", "url.full": s.Url, "nexus.user": s.User})
			return err
		}
		s.connId = s.nc.Id()
	}
	s.setState(StateServing)

	// Output
	logEvent(context.Background(), InfoLevel, s.Name+"/"+s.Path, EventNexusServingStarted, "nexus serving started", "", "", s.logMap())

	// Serve
	s.stats = &Stats{}
	if s.threadsSem == nil {
		s.threadsSem = newSemaphore(s.MaxThreads)
	}
	defer s.reportCapacity()()
	nc := s.nc
	for i := 1; i < s.Pulls+1; i++ {
		go s.taskPull(i, nc)
	}

	// Wait for signals
	if !shared {
		defer stopOnSignals(s.Name+"/"+s.Path, s.GracefulStop, s.Stop)()
	}

	// Wait until the nexus connection ends
	gracefulTimeout := &time.Timer{}
	wgDoneCh := make(chan (bool), 1)
	var stats <-chan time.Time // nil, so never ready, without a period
	if s.StatsPeriod > 0 {
		ticker := time.NewTicker(s.StatsPeriod)
		defer ticker.Stop()
		stats = ticker.C
	}
	var graceful bool
	for {
		select {
		case <-stats:
			if s.debugEnabled {
				logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusServingStats, "serving stats", "", "", s.logStatsMap())
			}
		case graceful = <-s.stopServeCh: // Someone called Stop() or GracefulStop()
			if !graceful {
				s.setStopping()
				if shared {
					logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusStopCompleted, "stop completed", "", "", ei.M{"type": "stop"})
					return nil
				}
				nc.Close()
				gracefulTimeout = time.NewTimer(time.Second)
				continue
			}
			if !s.isStopping() {
				s.setStopping()
				gracefulTimeout = time.NewTimer(s.GracefulExit)
				go func() {
					s.wg.Wait()
					wgDoneCh <- true
				}()
			}
		case <-wgDoneCh: // All workers finished
			if shared {
				logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusGracefulCompleted, "graceful stop completed", "", "", ei.M{"type": "graceful"})
				return nil
			}
			nc.Close()
			continue
		case <-gracefulTimeout.C: // Graceful timeout
			if !graceful {
				logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusStopCompleted, "stop completed", "", "", ei.M{"type": "stop"})
				return nil
			}
			if !shared {
				nc.Close()
			}
			err = fmt.Errorf("graceful: timeout after %s", s.GracefulExit.String())
			logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventNexusGracefulTimeout, "graceful stop timed out", "tasks still running after "+s.GracefulExit.String(), errClassTimeout, ei.M{"type": "graceful_timeout", "graceful_exit_s": s.GracefulExit.Seconds()})
			return err
		case <-nc.GetContext().Done(): // Nexus connection ended
			// This case can only fire when the connection context is done,
			// so GetContext().Err() is always non-nil here.
			if s.isStopping() {
				if graceful {
					logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusGracefulCompleted, "graceful stop completed", "", "", ei.M{"type": "graceful"})
				} else {
					logEvent(context.Background(), DebugLevel, s.Name+"/"+s.Path, EventNexusStopCompleted, "stop completed", "", "", ei.M{"type": "stop"})
				}
				return nil
			}
			err = fmt.Errorf("stop: nexus connection ended: %s", nc.GetContext().Err().Error())
			logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventNexusConnectionEnded, "nexus connection ended", nc.GetContext().Err().Error(), errClassConnection, ei.M{"type": "connection_ended"})
			return err
		}
	}
}

func (s *Service) taskPull(n int, nc *nexus.NexusConn) {
	for {
		// Exit if stopping serve
		if s.isStopping() {
			return
		}
		s.threadsSem.Acquire()
		if s.isStopping() {
			s.threadsSem.Release()
			return
		}

		// Make a task pull
		atomic.AddUint64(&s.stats.TaskPullsDone, 1)
		task, err := nc.TaskPull(s.Path, s.PullTimeout)
		if err != nil {
			if IsNexusErrCode(err, ErrTimeout) { // A timeout ocurred: pull again
				atomic.AddUint64(&s.stats.TaskPullTimeouts, 1)
				s.threadsSem.Release()
				continue
			}
			if !s.isStopping() && !IsNexusErrCode(err, ErrConnClosed) { // An error ocurred (bypass if cancelled because service stop)
				logEvent(context.Background(), ErrorLevel, s.Name+"/"+s.Path, EventNexusPullFailed, "task pull failed", err.Error(), nxotel.ErrorType(err), ei.M{"type": "pull_error", "pull_index": n})
				nc.Close()
			}
			s.threadsSem.Release()
			return
		}

		// The pull was already waiting when the stop began: give the task back
		// to the queue for another instance.
		if !s.beginTask() {
			if _, err := task.Reject(); err != nil && !IsNexusErrCode(err, ErrConnClosed) {
				logEvent(context.Background(), WarnLevel, s.Name+"/"+s.Path, EventNexusErrorSendFailed, "could not return task to the queue", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_error", "rpc.method": fullMethod(task.Path, task.Method)})
			}
			s.threadsSem.Release()
			return
		}

		// A task has been pulled
		atomic.AddUint64(&s.stats.TasksPulled, 1)
		wtask := &Task{Task: *task, Service: s}

		// Get method or global handler. With a global handler we cannot tell
		// which methods exist, so telemetry treats them as unknown.
		m, known := s.handler, false
		if m == nil {
			m, known = s.methods[wtask.Method]
		}

		go func() {
			defer s.threadsSem.Release()
			defer s.wg.Done()
			s.serveTask(n, wtask, m, known)
		}()
	}
}

// serveTask runs a pulled task. Whatever happens to it, it leaves one span, one
// measure and one task.serve line that agree. m is nil when the method does not
// exist; known tells whether t.Method is one of the declared methods.
func (s *Service) serveTask(n int, t *Task, m *method, known bool) {
	defer s.stats.taskStarted()()

	if t.Tags == nil {
		t.Tags = map[string]interface{}{}
	}
	start := rpcOtel.Start
	if !known {
		start = rpcOtel.StartUnknown
	}
	ctx, call := start(extractTraceparent(t.Params), t.fullMethod())
	ctx, t.outcome = logging.WithOutcome(ctx)
	t.Ctx = ctx
	t.BindContext(ctx) // also for the calls that take no context
	if wait, ok := recordWait(t, known); ok {
		t.wait = &wait
	}

	// Sanitize params once; reused by all log statements below.
	var params interface{}
	if m != nil && (m.paramsInLogs || m.enableResponseResultLog) {
		params = sanitizeAndView(t.Params, m.redactParams, m.paramsMaxLen)
	}

	defer func() { s.finishTask(n, t, m, call, params) }()
	defer func() {
		if r := recover(); r != nil {
			s.taskPanicked(n, t, r)
		}
	}()

	if m == nil {
		atomic.AddUint64(&s.stats.TasksMethodNotFound, 1)
		s.rejectTask(t, ErrMethodNotFound, "")
		return
	}

	// Debug: the canonical line for the task is task.serve.
	if !m.disablePullLog {
		fields := ei.M{"type": "pull", "pull_index": n, "task_id": t.Id, "rpc.method": t.fullMethod(), "user": t.User}
		if m.paramsInLogs {
			fields["params"] = params
		}
		logEvent(t.Ctx, DebugLevel, s.Name+"/"+s.Path, EventTaskPulled, "task pulled", "", "", fields)
	}

	s.runTask(t, m, params)
	atomic.AddUint64(&s.stats.TasksServed, 1)
}

// runTask answers t: with a pact, with an error if its input is not valid, or
// by calling its handler.
func (s *Service) runTask(t *Task, m *method, params interface{}) {
	// Pact: return mock
	metadata := ei.N(t.Params).M("@metadata").MapStrZ()
	if ei.N(metadata).M("pact").BoolZ() {
		for _, pact := range m.pacts {
			if pactm, err := ei.N(pact.input).MapStr(); err == nil {
				pactm["@metadata"] = metadata
				if reflect.DeepEqual(pactm, t.Params) {
					if _, err = t.SendResultCtx(t.Ctx, pact.output); err != nil {
						logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventNexusResultSendFailed, "could not send result to caller", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_result", "rpc.method": t.fullMethod()})
					}
					return
				}
			}
		}
		s.rejectTask(t, ErrPactNotDefined, ErrStr[ErrPactNotDefined])
		return
	}

	// Validate input schema
	if m.inSchema != nil {
		result, err := m.inSchema.validator.Validate(gojsonschema.NewGoLoader(t.Params))
		if err != nil { // Error with schemas
			s.rejectTask(t, ErrInvalidParams, fmt.Sprintf("jsonschema validation failed: %s", err.Error()))
			return
		}
		if !result.Valid() { // Schema validation error
			s.rejectTask(t, ErrInvalidParams, fmt.Sprintf("jsonschema validation failed: %s", schemaValidationErr(result)))
			return
		}
	}

	// Execute the task
	f := m.f
	if ei.N(t.Params).M("@metadata").M("testing").BoolZ() {
		if m.testf == nil {
			s.rejectTask(t, ErrTestingMethodNotProvided, ErrStr[ErrTestingMethodNotProvided])
			return
		}
		f = m.testf
	}
	started := time.Now()
	f(t)
	took := time.Since(started)

	if m.logOnTimeExceeded > 0 && took > m.logOnTimeExceeded {
		fields := ei.M{"type": "task_time_exceeded", "rpc.method": t.fullMethod(), "user": t.User, "duration_s": took.Seconds(), "threshold_s": m.logOnTimeExceeded.Seconds()}
		if m.paramsInLogs {
			fields["params"] = params
		}
		for k, v := range t.outcome.Fields() {
			fields[k] = v
		}
		logEvent(t.Ctx, WarnLevel, s.Name+"/"+s.Path, EventTaskTimeExceeded, "task serving exceeded time limit", "", "", fields)
	}

	s.validateOutput(t, m.resSchema, "@local-response-result", "result schema validation failed")
	s.validateOutput(t, m.errSchema, "@local-response-error", "error schema validation failed")
}

// validateOutput logs when the response kept in tag does not match its schema.
// The response has already been sent.
func (s *Service) validateOutput(t *Task, schema *methodSchema, tag, msg string) {
	if schema == nil || t.Tags[tag] == nil {
		return
	}
	problem := ""
	if result, err := schema.validator.Validate(gojsonschema.NewGoLoader(t.Tags[tag])); err != nil {
		problem = err.Error()
	} else if !result.Valid() {
		problem = schemaValidationErr(result)
	}
	if problem != "" {
		logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventTaskOutputSchemaInvalid, msg, problem, errClassInvalidInput, ei.M{"type": "output_schema_error", "rpc.method": t.fullMethod()})
	}
}

// rejectTask answers t with an error without running its handler.
func (s *Service) rejectTask(t *Task, code int, message string) {
	shown := message
	if shown == "" {
		shown = ErrStr[code]
	}
	t.Tags["@local-response-error"] = &JsonRpcErr{Cod: code, Mess: shown}
	if _, err := t.SendErrorCtx(t.Ctx, code, message, nil); err != nil {
		logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventNexusErrorSendFailed, "could not send error to caller", err.Error(), nxotel.ErrorType(err), ei.M{"type": "send_error", "rpc.method": t.fullMethod()})
	}
}

// taskPanicked logs a panic of the handler and answers the caller. The stack
// stays in the log: the caller has no use for it and must not see our code.
func (s *Service) taskPanicked(n int, t *Task, r interface{}) {
	atomic.AddUint64(&s.stats.TasksPanic, 1)
	err, ok := r.(error)
	if !ok {
		err = fmt.Errorf("pkg: %v", r)
	}
	logEvent(t.Ctx, ErrorLevel, s.Name+"/"+s.Path, EventTaskException, t.fullMethod()+" panicked", err.Error(), errClassInternal, ei.M{"type": "task_exception", "pull_index": n, "task_id": t.Id, "rpc.method": t.fullMethod(), "exception.type": fmt.Sprintf("%T", r), "exception.stacktrace": string(debug.Stack())})
	s.rejectTask(t, ErrInternal, err.Error())
}

// finishTask closes the telemetry of t and writes its canonical line: one
// task.serve per task, INFO when it was served, WARN when the service rejected
// it or did only a part of it (see logging.Incomplete), and ERROR when something
// failed.
func (s *Service) finishTask(n int, t *Task, m *method, call *nxotel.Call, params interface{}) {
	fields := ei.M{"type": "task_completed", "pull_index": n, "task_id": t.Id, "rpc.method": t.fullMethod(), "user": t.User}
	if m != nil && m.paramsInLogs {
		fields["params"] = params
	}
	if t.wait != nil {
		fields["nexus.wait_s"] = *t.wait
	}
	if m != nil && m.enableResponseResultLog && t.Tags["@local-response-result"] != nil {
		fields["result"] = sanitizeAndView(t.Tags["@local-response-result"], m.redactParams, m.paramsMaxLen)
	}
	rpcErr, _ := t.Tags["@local-response-error"].(*JsonRpcErr)
	// What the handler, or the code that it calls, told with logging.AddFinal and
	// logging.Incomplete. Its error.type refines the class derived from the
	// JSON-RPC code.
	merged, incomplete, cause := t.outcome.Close(rpcErr != nil)
	class, refined := merged["error.type"]
	delete(merged, "error.type")
	for k, v := range merged {
		fields[k] = v
	}

	if incomplete != "" {
		// The caller got its answer, so it is not an error of the call.
		call.SetAttributes(attribute.String(logging.AttrOutcome, logging.OutcomeIncomplete))
		fields["duration_s"] = call.End(nil).Seconds()
		if refined {
			fields["error.type"] = class
		}
		if cause != nil {
			fields["error.type"], fields["exception.message"] = nxotel.ErrorType(cause), cause.Error()
		}
		logEvent(t.Ctx, WarnLevel, s.Name+"/"+s.Path, EventTaskServe, t.fullMethod()+" incomplete: "+incomplete, "", "", fields)
		return
	}
	if rpcErr == nil {
		fields["duration_s"] = call.End(nil).Seconds()
		logEvent(t.Ctx, InfoLevel, s.Name+"/"+s.Path, EventTaskServe, t.fullMethod()+" ok", "", "", fields)
		return
	}
	errorType := nxotel.ErrorType(rpcErr)
	if refined {
		errorType = fmt.Sprint(class)
	}
	fields["duration_s"] = call.EndWithType(rpcErr, errorType).Seconds()
	fields["rpc.status_code"] = strconv.Itoa(rpcErr.Cod)
	// The reason that the handler gave for the log, which the caller does not get.
	reason, _ := merged["error.reason"].(string)
	if reason == "" {
		reason = rpcErr.Mess
	}
	if reason == "" {
		reason = ErrStr[rpcErr.Cod]
	}
	if reason == "" {
		reason = rpcErr.Error()
	}
	level, outcome := ErrorLevel, " failed"
	if nxotel.IsRejection(errorType) {
		level, outcome = WarnLevel, " rejected"
	}
	logEvent(t.Ctx, level, s.Name+"/"+s.Path, EventTaskServe, t.fullMethod()+outcome, reason, errorType, fields)
}

// GetStats returns the service stats
func (s *Service) GetStats() *Stats {
	return &Stats{
		TaskPullsDone:       atomic.LoadUint64(&s.stats.TaskPullsDone),
		TaskPullTimeouts:    atomic.LoadUint64(&s.stats.TaskPullTimeouts),
		TasksMethodNotFound: atomic.LoadUint64(&s.stats.TasksMethodNotFound),
		TasksPanic:          atomic.LoadUint64(&s.stats.TasksPanic),
		TasksPulled:         atomic.LoadUint64(&s.stats.TasksPulled),
		TasksServed:         atomic.LoadUint64(&s.stats.TasksServed),
		TasksRunning:        atomic.LoadUint64(&s.stats.TasksRunning),
	}
}

// Log allows to log from the service with the default format used by nxsugar
func (s *Service) Log(level string, message string, args ...interface{}) {
	s.LogCtx(context.Background(), level, message, args...)
}

// LogCtx is the context-aware variant of Log; when ctx carries an OTel span,
// trace_id / span_id are auto-injected by the slog handler.
func (s *Service) LogCtx(ctx context.Context, level string, message string, args ...interface{}) {
	fields := map[string]interface{}{}
	connid := s.getConnid()
	if connid != "" {
		fields["connid"] = connid
	}
	LogWithFieldsCtx(ctx, level, s.Name+"/"+s.Path, fields, message, args...)
}

// LogWithFields allows to log from the service with the default format used by nxsugar adding some custom fields
func (s *Service) LogWithFields(level string, fields map[string]interface{}, message string, args ...interface{}) {
	s.LogWithFieldsCtx(context.Background(), level, fields, message, args...)
}

// LogWithFieldsCtx is the context-aware variant of LogWithFields.
func (s *Service) LogWithFieldsCtx(ctx context.Context, level string, fields map[string]interface{}, message string, args ...interface{}) {
	if fields == nil {
		fields = map[string]interface{}{}
	}
	connid := s.getConnid()
	if connid != "" {
		fields["connid"] = connid
	}
	LogWithFieldsCtx(ctx, level, s.Name+"/"+s.Path, fields, message, args...)
}

// String returns some service info as a stirng
func (s *Service) String() string {
	if s.sharedConn {
		return fmt.Sprintf("config: url=%s user=%s connid=%s version=%s path=%s pulls=%d pullTimeout=%s maxThreads=%d logLevel=%s statsPeriod=%s gracefulExit=%s", s.Url, s.User, s.getConnid(), s.Version, s.Path, s.Pulls, s.PullTimeout.String(), s.MaxThreads, s.LogLevel, s.StatsPeriod.String(), s.GracefulExit.String())
	}
	return fmt.Sprintf("config: url=%s user=%s connid=%s version=%s path=%s pulls=%d pullTimeout=%s maxThreads=%d logLevel=%s statsPeriod=%s gracefulExit=%s", s.Url, s.User, s.getConnid(), s.Version, s.Path, s.Pulls, s.PullTimeout.String(), s.MaxThreads, s.LogLevel, s.StatsPeriod.String(), s.GracefulExit.String())
}

func (s *Service) logMap() map[string]interface{} {
	return ei.M{
		"type":                "start",
		"url.full":            s.Url,
		"nexus.user":          s.User,
		"connid":              s.getConnid(),
		"nexus.version":       s.Version,
		"nexus.path":          s.Path,
		"nexus.pulls":         s.Pulls,
		"nexus.pull_timeout":  s.PullTimeout.String(),
		"nexus.max_threads":   s.MaxThreads,
		"nexus.log_level":     s.LogLevel,
		"nexus.stats_period":  s.StatsPeriod.String(),
		"nexus.graceful_exit": s.GracefulExit.String(),
	}
}

func (s *Service) logStatsMap() map[string]interface{} {
	nst := s.GetStats()
	return ei.M{
		"threads_used":           s.threadsSem.Used(),
		"threads_max":            s.threadsSem.Cap(),
		"task_pulls_done":        nst.TaskPullsDone,
		"task_pull_timeouts":     nst.TaskPullTimeouts,
		"tasks_pulled":           nst.TasksPulled,
		"tasks_panic":            nst.TasksPanic,
		"tasks_method_not_found": nst.TasksMethodNotFound,
		"tasks_served":           nst.TasksServed,
		"tasks_running":          nst.TasksRunning,
	}
}
