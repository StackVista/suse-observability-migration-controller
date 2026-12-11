package resize_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func TestRunPreflightFailureMakesNoWrites(t *testing.T) {
	o := objs("kafka", 1, "50Gi", "60Gi", true)
	o[1] = STS("kafka", "data", "50Gi", "io2")
	e := newEnv(o...)
	e.c.ClearActions()
	err := e.run(context.Background())
	if !errors.Is(err, resize.ErrPreflight) {
		t.Fatalf("err = %v", err)
	}
	if len(e.rec.Events) == 0 || e.rec.Events[len(e.rec.Events)-1].Type != "Warning" {
		t.Errorf("events: %+v", e.rec.Events)
	}
	if w := writes(e.c); len(w) != 0 {
		t.Errorf("writes = %d", len(w))
	}
}

func TestK8sRecorderWritesOnFlush(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientset()
	r := events.NewK8s(c, clock.NewFake(clock.Real{}.Now()), slog.New(slog.NewTextHandler(io.Discard, nil)))
	r.Normal(events.PVCRef(NS, "p"), "VolumeResized", "ok")
	r.Warning(events.StatefulSetRef(NS, "s"), "X", "bad")
	if len(c.Actions()) != 0 {
		t.Fatal("events must be buffered until Flush")
	}
	r.Flush(ctx)
	if len(c.Actions()) != 2 {
		t.Fatalf("actions = %d", len(c.Actions()))
	}
	r.Flush(ctx)
	if len(c.Actions()) != 2 {
		t.Fatal("second flush must be empty")
	}
}
