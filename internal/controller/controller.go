// Package controller runs one pass per process start: pre-ready steps, then
// a latched readiness, then post-ready steps.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/lease"
)

// Phase is when a step runs relative to readiness.
type Phase int

const (
	PreReady Phase = iota
	PostReady
)

func (p Phase) String() string {
	if p == PreReady {
		return "pre-ready"
	}
	return "post-ready"
}

// Step is one unit of migration work. Steps must be safe to re-run.
type Step interface {
	Name() string
	Phase() Phase
	Run(ctx context.Context) error
}

// Event reasons.
const (
	ReasonStepFailed = "MigrationStepFailed"
	ReasonReady      = "MigrationReady"
	flushTimeout     = 10 * time.Second
)

// Controller runs the steps of one pass.
type Controller struct {
	Namespace string
	Holder    string
	Client    kubernetes.Interface
	Steps     []Step
	Recorder  events.Recorder
	Log       *slog.Logger
	Lease     lease.Options
	// Backoff bounds the wait between failed pre-ready attempts.
	BackoffMin, BackoffMax time.Duration

	ready atomic.Bool
}

// Ready reports whether the pre-ready steps have finished. It never resets.
func (c *Controller) Ready() bool { return c.ready.Load() }

// Run executes the pass and returns when ctx ends or the pass is done.
// Pre-ready failures are retried until ctx ends; post-ready failures are only
// reported.
func (c *Controller) Run(ctx context.Context) error {
	delay := c.BackoffMin
	for {
		err := c.attempt(ctx, PreReady)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.Log.Error("pre-ready steps failed; retrying", "error", err, "retry_in", delay)
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		delay = min(2*delay, c.BackoffMax)
	}
	c.ready.Store(true)
	c.Log.Info("ready")
	c.Recorder.Normal(c.ref(), ReasonReady, "pre-ready migration steps finished")
	c.flush()
	if err := c.attempt(ctx, PostReady); err != nil && ctx.Err() == nil {
		c.Log.Error("post-ready steps failed", "error", err)
	}
	return nil
}

// attempt runs every step of phase in order under the Lease.
func (c *Controller) attempt(ctx context.Context, phase Phase) (err error) {
	held, runCtx, err := lease.Acquire(ctx, c.Client, c.Namespace, c.Holder, c.Lease)
	if err != nil {
		return err
	}
	defer held.Release()
	defer c.flush()
	var errs []error
	for _, s := range c.Steps {
		if s.Phase() != phase {
			continue
		}
		c.Log.Info("step started", "step", s.Name(), "phase", phase.String())
		if err := s.Run(runCtx); err != nil {
			if cause := context.Cause(runCtx); runCtx.Err() != nil && errors.Is(cause, lease.ErrLost) {
				err = cause
			}
			if ctx.Err() == nil {
				c.Recorder.Warning(c.ref(), ReasonStepFailed, fmt.Sprintf("%s step %s failed: %v", phase, s.Name(), err))
			}
			err = fmt.Errorf("step %s: %w", s.Name(), err)
			if phase == PreReady {
				return err
			}
			errs = append(errs, err)
			continue
		}
		c.Log.Info("step finished", "step", s.Name(), "phase", phase.String())
	}
	return errors.Join(errs...)
}

func (c *Controller) ref() corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: c.Namespace, Name: c.Holder}
}

func (c *Controller) flush() {
	fc, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	c.Recorder.Flush(fc)
}

// Handler serves /healthz (always OK) and /readyz (OK once Ready).
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !c.Ready() {
			http.Error(w, "pre-ready steps not finished", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// Serve listens on addr until ctx ends.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sc, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sc)
	}()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
