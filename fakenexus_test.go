package nxsugar

import (
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// queued is how long ago the pushed tasks say that they were created.
const queued = 3 * time.Second

// fakeNexus is a Nexus server: pushed tasks wait for whoever pulls their path,
// results go back to whoever pushed, and rejected tasks return to the queue.
type fakeNexus struct {
	mu       sync.Mutex
	queues   map[string]chan map[string]interface{}
	reply    map[string]func(result, err interface{})
	pulled   map[string]map[string]interface{}
	rejected int
	service  net.Conn // the connection that logged in
}

func startNexus(t *testing.T) (string, *fakeNexus) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	b := &fakeNexus{
		queues: map[string]chan map[string]interface{}{},
		reply:  map[string]func(a, b interface{}){},
		pulled: map[string]map[string]interface{}{},
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go b.serve(c)
		}
	}()
	return l.Addr().String(), b
}

func (b *fakeNexus) queue(path string) chan map[string]interface{} {
	path = strings.TrimSuffix(path, ".")
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.queues[path] == nil {
		b.queues[path] = make(chan map[string]interface{}, 10)
	}
	return b.queues[path]
}

// waiting returns how many tasks are in the queue of path.
func (b *fakeNexus) waiting(path string) int { return len(b.queue(path)) }

func (b *fakeNexus) serve(c net.Conn) {
	var wmu sync.Mutex
	dec, enc := json.NewDecoder(c), json.NewEncoder(c)
	closed := make(chan struct{})
	defer close(closed)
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
			b.mu.Lock()
			b.service = c
			b.mu.Unlock()
			reply(map[string]interface{}{"connid": "c1"}, nil)
		case "task.push":
			full := req.Params["method"].(string)
			dot := strings.LastIndex(full, ".")
			b.mu.Lock()
			id := fmt.Sprint("t", len(b.reply))
			b.reply[id] = reply
			b.mu.Unlock()
			b.queue(full[:dot]) <- map[string]interface{}{"taskid": id, "path": full[:dot+1], "method": full[dot+1:], "params": req.Params["params"], "creationTime": time.Now().Add(-queued).Format(time.RFC3339Nano)}
		case "task.pull":
			seconds, _ := req.Params["timeout"].(float64)
			queue := b.queue(req.Params["prefix"].(string))
			go func() {
				select {
				case task := <-queue:
					b.mu.Lock()
					b.pulled[task["taskid"].(string)] = task
					b.mu.Unlock()
					reply(task, nil)
				case <-time.After(time.Duration(seconds * float64(time.Second))):
					reply(nil, map[string]interface{}{"code": ErrTimeout, "message": "Timeout"})
				case <-closed:
				}
			}()
		case "task.reject":
			b.mu.Lock()
			b.rejected++
			task := b.pulled[req.Params["taskid"].(string)]
			b.mu.Unlock()
			b.queue(task["path"].(string)) <- task
			reply(true, nil)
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
