// Package resize grows PVCs to their desired size: plan, pre-flight, then the
// phased execution that ends with orphan-deleting the StatefulSets whose
// volumeClaimTemplates changed. The caller recreates them.
package resize

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/preflight"
	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

// Config is the resize configuration.
type Config struct {
	Namespace string
	// OfflineStorageClasses lists classes whose driver only expands detached volumes.
	OfflineStorageClasses []string
}

// ErrPreflight means the plan or pre-flight found a failure; nothing was changed.
var ErrPreflight = errors.New("pre-flight failed")

// Event reasons recorded by the runner.
const (
	ReasonPreflightFailed = "PreflightFailed"
	ReasonResized         = "VolumeResized"
	ReasonResizeFail      = "VolumeResizeFailed"
	ReasonInfeasible      = "VolumeResizeInfeasible"
	flushTimeout          = 10 * time.Second
	maxRestarts           = 3
)

// Deps are the collaborators of a run, replaced by fakes in tests.
type Deps struct {
	Client   kubernetes.Interface
	Planner  plan.Planner
	Checker  storageclass.Checker
	Executor execute.Executor
	Recorder events.Recorder
	Out      io.Writer
	Log      *slog.Logger
}

// Run plans the targets against ls and executes the plan.
func Run(ctx context.Context, cfg Config, d Deps, targets []target.Target, ls live.State) error {
	p := d.Planner.Plan(targets, ls)
	for _, w := range p.Warnings {
		d.Recorder.Warning(ref(cfg.Namespace, w), w.Reason, w.Message)
	}
	failures, err := preflight.Check(ctx, p, targets, ls, d.Checker)
	if err != nil {
		return err
	}
	printPlan(d.Out, cfg, p, failures)
	if len(failures) > 0 {
		for _, f := range failures {
			d.Recorder.Warning(ref(cfg.Namespace, f), f.Reason, f.Message)
		}
		return fmt.Errorf("%w: %d failure(s)", ErrPreflight, len(failures))
	}
	if !p.HasChanges() {
		return nil
	}
	r := &runner{ctx: ctx, cfg: cfg, d: d, ls: ls, runID: newRunID()}
	return r.run(p, targets)
}

func ref(ns string, f plan.Finding) corev1.ObjectReference {
	if f.Kind == "PersistentVolumeClaim" {
		return events.PVCRef(ns, f.Name)
	}
	return events.StatefulSetRef(ns, f.Name)
}

func printPlan(w io.Writer, cfg Config, p plan.Plan, failures []plan.Finding) {
	if !p.HasChanges() && len(p.Warnings) == 0 && len(failures) == 0 {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "resize plan namespace=%s\n", cfg.Namespace)
	for _, it := range p.Items {
		fmt.Fprintf(&b, "statefulset/%s\n", it.StatefulSet)
		for _, e := range it.Expand {
			fmt.Fprintf(&b, "  expand pvc/%s %s -> %s\n", e.Name, e.From.String(), e.To.String())
		}
		for _, c := range it.TemplateChanges {
			fmt.Fprintf(&b, "  template %s %s -> %s\n", c.VCT, c.From.String(), c.To.String())
		}
		if it.Recreate {
			fmt.Fprintln(&b, "  recreate statefulset (orphan delete)")
		}
	}
	for _, x := range p.Warnings {
		fmt.Fprintf(&b, "warning: %s/%s %s: %s\n", x.Kind, x.Name, x.Reason, x.Message)
	}
	for _, x := range failures {
		fmt.Fprintf(&b, "failure: %s/%s %s: %s\n", x.Kind, x.Name, x.Reason, x.Message)
	}
	_, _ = io.WriteString(w, b.String())
}
