package nxsugar

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/jaracil/ei"
)

// stopOnSignals calls graceful on the first SIGINT or SIGTERM (what Kubernetes
// sends on every deploy) and hard on the second one. The returned function
// ends the wait and must be called.
func stopOnSignals(logPath string, graceful, hard func()) (release func()) {
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		for _, step := range []struct {
			event, eventType, msg string
			stop                  func()
		}{
			{EventNexusGracefulRequested, "graceful_requested", "graceful stop requested by signal", graceful},
			{EventNexusStopRequested, "stop_requested", "hard stop requested by signal", hard},
		} {
			select {
			case sig := <-signals:
				logEvent(context.Background(), DebugLevel, logPath, step.event, step.msg, "", "", ei.M{"type": step.eventType, "signal": sig.String()})
				step.stop()
			case <-done:
				return
			}
		}
	}()
	return func() {
		signal.Stop(signals)
		close(done)
	}
}

// resetStop leaves the service ready to receive GracefulStop and Stop.
func (s *Service) resetStop() {
	s.stopServeCh = make(chan bool, 2)
	s.stopLock = &sync.Mutex{}
	s.stopping = false
	s.wg = &sync.WaitGroup{}
}

func (s *Service) isStopping() bool {
	s.stopLock.Lock()
	defer s.stopLock.Unlock()
	return s.stopping
}

func (s *Service) setStopping() {
	s.stopLock.Lock()
	defer s.stopLock.Unlock()
	s.stopping = true
}

// beginTask counts a task as running, or returns false if the service is
// stopping. Both under the same lock: once setStopping returns, waiting for wg
// waits for every accepted task. The caller must call wg.Done.
func (s *Service) beginTask() bool {
	s.stopLock.Lock()
	defer s.stopLock.Unlock()
	if s.stopping {
		return false
	}
	s.wg.Add(1)
	return true
}
