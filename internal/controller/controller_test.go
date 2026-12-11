package controller_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/controller"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/lease"
)

type step struct {
	name  string
	phase controller.Phase
	mu    sync.Mutex
	fails int
	calls int
	ready func() bool
	seen  []bool
}

func (s *step) Name() string            { return s.name }
func (s *step) Phase() controller.Phase { return s.phase }
func (s *step) Run(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.ready != nil {
		s.seen = append(s.seen, s.ready())
	}
	if s.calls <= s.fails {
		return errors.New("boom")
	}
	return nil
}

func newController(steps ...controller.Step) (*controller.Controller, *events.Fake) {
	rec := &events.Fake{}
	return &controller.Controller{
		Namespace: "ns", Holder: "pod-1", Client: fake.NewClientset(), Steps: steps, Recorder: rec,
		Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Lease:      lease.Options{RetryEvery: time.Millisecond, RenewEvery: time.Hour},
		BackoffMin: time.Millisecond, BackoffMax: 4 * time.Millisecond,
	}, rec
}

func readyz(c *controller.Controller) int {
	w := httptest.NewRecorder()
	c.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return w.Code
}

func TestPassRetriesPreReadyThenLatchesReady(t *testing.T) {
	var c *controller.Controller
	pre := &step{name: "pre", phase: controller.PreReady, fails: 2}
	post := &step{name: "post", phase: controller.PostReady, fails: 1}
	c, rec := newController(post, pre)
	pre.ready, post.ready = c.Ready, c.Ready
	if readyz(c) != http.StatusServiceUnavailable {
		t.Fatal("ready before the pass")
	}
	if err := c.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pre.calls != 3 || post.calls != 1 {
		t.Errorf("calls pre=%d post=%d", pre.calls, post.calls)
	}
	for _, r := range pre.seen {
		if r {
			t.Error("ready while pre-ready steps ran")
		}
	}
	if len(post.seen) != 1 || !post.seen[0] {
		t.Error("post-ready step ran before ready")
	}
	if readyz(c) != http.StatusOK {
		t.Error("not ready after the pass, or the post-ready failure reset it")
	}
	n := 0
	for _, r := range rec.Reasons() {
		if r == controller.ReasonStepFailed {
			n++
		}
	}
	if n != 3 {
		t.Errorf("step failure events = %d, reasons %v", n, rec.Reasons())
	}
}

func TestPassStopsOnCancelWithoutReady(t *testing.T) {
	pre := &step{name: "pre", phase: controller.PreReady, fails: 1 << 30}
	c, _ := newController(pre)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := c.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if c.Ready() {
		t.Error("ready after failures")
	}
}

func TestHealthzAlwaysOK(t *testing.T) {
	c, _ := newController()
	w := httptest.NewRecorder()
	c.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Errorf("code = %d", w.Code)
	}
}
