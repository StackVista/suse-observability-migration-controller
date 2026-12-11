package resize

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/state"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

func newRunID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type claim struct {
	pvc     *corev1.PersistentVolumeClaim
	ordinal int
	vct     string
	desired resource.Quantity
	from    *resource.Quantity
}

type work struct {
	it       plan.Item
	sts      *appsv1.StatefulSet
	tgt      *target.Target
	claims   []claim
	restarts int
	offline  bool
}

func (r *runner) failed(w *work, err error) error {
	var inf *execute.ErrResizeInfeasible
	if err != nil && r.ctx.Err() == nil && !errors.As(err, &inf) {
		r.d.Recorder.Warning(events.StatefulSetRef(r.cfg.Namespace, w.it.StatefulSet), ReasonResizeFail, err.Error())
	}
	return err
}

func (r *runner) flush() {
	fc, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	r.d.Recorder.Flush(fc)
}

type runner struct {
	ctx   context.Context
	cfg   Config
	d     Deps
	ls    live.State
	runID string
}

// run executes the plan in three phases so that no StatefulSet is deleted
// before every online resize has settled: (A) mark and patch all PVCs,
// (B) settle every claim, (C) offline items, then the online orphan-deletes.
// Offline items go first in (C) so their failure leaves the online StatefulSets intact.
func (r *runner) run(p plan.Plan, ts []target.Target) error {
	works := make([]*work, 0, len(p.Items))
	for _, it := range p.Items {
		w := &work{it: it, sts: r.ls.StatefulSets[it.StatefulSet]}
		for i := range ts {
			if ts[i].StatefulSet == it.StatefulSet {
				w.tgt = &ts[i]
			}
		}
		if w.tgt == nil {
			return fmt.Errorf("no target for statefulset %s", it.StatefulSet)
		}
		w.claims = collect(it, w.tgt, r.ls)
		w.offline = r.offline(w.claims)
		works = append(works, w)
	}
	for _, w := range works {
		if err := r.expand(w); err != nil {
			return r.failed(w, err)
		}
		r.flush()
	}
	for _, w := range works {
		if w.offline {
			continue
		}
		if err := r.settle(w); err != nil {
			return r.failed(w, err)
		}
		r.flush()
	}
	for _, offline := range []bool{true, false} {
		for _, w := range works {
			if w.offline != offline {
				continue
			}
			if err := r.finish(w); err != nil {
				return r.failed(w, err)
			}
			r.flush()
		}
	}
	return nil
}

func (r *runner) expand(w *work) (err error) {
	if w.sts != nil {
		if w.sts, err = markExpanding(r.ctx, r.d, w.sts, w.tgt, r.runID); err != nil {
			return err
		}
	}
	if w.offline {
		return nil
	}
	for _, c := range w.claims {
		if c.from == nil {
			continue
		}
		if err := r.d.Executor.Expand(r.ctx, c.pvc, c.desired); err != nil {
			return err
		}
	}
	return nil
}

// offline reports whether any claim to resize uses a StorageClass listed as offline-only.
func (r *runner) offline(claims []claim) bool {
	for _, c := range claims {
		sc := c.pvc.Spec.StorageClassName
		if sc == nil {
			continue
		}
		for _, o := range r.cfg.OfflineStorageClasses {
			if *sc == o {
				return true
			}
		}
	}
	return false
}

func (r *runner) settle(w *work) (err error) {
	w.restarts, err = settle(r.ctx, r.cfg, r.d, w.claims)
	return err
}

func (r *runner) finish(w *work) error {
	recreated := false
	switch {
	case w.offline:
		if w.sts != nil {
			if err := r.d.Executor.OrphanDelete(r.ctx, w.sts); err != nil {
				return err
			}
		}
		if err := r.offlineResize(w); err != nil {
			return err
		}
		recreated = true
	case w.it.Recreate && w.sts != nil:
		if err := r.d.Executor.OrphanDelete(r.ctx, w.sts); err != nil {
			return err
		}
		recreated = true
	case w.sts != nil:
		if err := clearPhase(r.ctx, r.d, w.sts); err != nil {
			return err
		}
	}
	_, _ = fmt.Fprintf(r.d.Out, "statefulset/%s expanded=%d restarted=%d recreated=%t offline=%t\n",
		w.it.StatefulSet, len(w.it.Expand), w.restarts, recreated, w.offline)
	return nil
}

func (r *runner) offlineResize(w *work) error {
	var all []*corev1.PersistentVolumeClaim
	for _, v := range w.tgt.VCTs {
		for _, c := range r.ls.ClaimsFor(v.Name, w.tgt.StatefulSet) {
			all = append(all, c.PVC)
		}
	}
	if err := r.d.Executor.DeletePods(r.ctx, all); err != nil {
		return err
	}
	for _, c := range w.claims {
		if c.from == nil {
			continue
		}
		if err := r.d.Executor.Expand(r.ctx, c.pvc, c.desired); err != nil {
			return err
		}
	}
	for _, c := range w.claims {
		if err := r.d.Executor.AwaitControllerResize(r.ctx, c.pvc, c.desired); err != nil {
			return resizeErr(r.cfg, r.d, c, err)
		}
		resized(r.cfg, r.d, c)
	}
	return nil
}

func collect(it plan.Item, tgt *target.Target, ls live.State) []claim {
	expand := map[string]resource.Quantity{}
	for _, e := range it.Expand {
		expand[e.Name] = e.From
	}
	var out []claim
	for _, v := range tgt.VCTs {
		for _, c := range ls.ClaimsFor(v.Name, tgt.StatefulSet) {
			cl := claim{pvc: c.PVC, ordinal: c.Ordinal, vct: v.Name, desired: v.Storage}
			if from, ok := expand[c.PVC.Name]; ok {
				cl.from = &from
				out = append(out, cl)
				continue
			}
			req := c.PVC.Spec.Resources.Requests[corev1.ResourceStorage]
			if req.Cmp(v.Storage) == 0 && execute.NeedsAwait(c.PVC, v.Storage) {
				out = append(out, cl)
			}
		}
	}
	return out
}

func markExpanding(ctx context.Context, d Deps, sts *appsv1.StatefulSet, tgt *target.Target, runID string) (*appsv1.StatefulSet, error) {
	var largest resource.Quantity
	for _, v := range tgt.VCTs {
		if v.Storage.Cmp(largest) > 0 {
			largest = v.Storage
		}
	}
	meta := &metav1.ObjectMeta{}
	state.SetStatefulSet(meta, state.PhaseExpanding, largest, runID)
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": meta.Annotations}})
	if err != nil {
		return nil, err
	}
	out, err := d.Client.AppsV1().StatefulSets(sts.Namespace).Patch(ctx, sts.Name, types.MergePatchType, body, metav1.PatchOptions{FieldManager: execute.FieldManager})
	if err != nil {
		return nil, fmt.Errorf("annotate statefulset %s: %w", sts.Name, err)
	}
	return out, nil
}

func clearPhase(ctx context.Context, d Deps, sts *appsv1.StatefulSet) error {
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]any{
		state.KeyPhase: nil, state.KeyDesired: nil, state.KeyRunID: nil,
	}}})
	if err != nil {
		return err
	}
	_, err = d.Client.AppsV1().StatefulSets(sts.Namespace).Patch(ctx, sts.Name, types.MergePatchType, body, metav1.PatchOptions{FieldManager: execute.FieldManager})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("clear phase on statefulset %s: %w", sts.Name, err)
	}
	return nil
}

func settle(ctx context.Context, cfg Config, d Deps, claims []claim) (int, error) {
	var needRestart, done []claim
	for _, c := range claims {
		out, err := d.Executor.AwaitResize(ctx, c.pvc, c.desired)
		if err != nil {
			return 0, resizeErr(cfg, d, c, err)
		}
		switch out {
		case execute.NeedsRestart:
			needRestart = append(needRestart, c)
		default:
			done = append(done, c)
		}
	}
	sort.SliceStable(needRestart, func(i, j int) bool { return needRestart[i].ordinal > needRestart[j].ordinal })
	restarts := 0
	for _, c := range needRestart {
		for attempt := 0; ; attempt++ {
			fresh, err := d.Client.CoreV1().PersistentVolumeClaims(cfg.Namespace).Get(ctx, c.pvc.Name, metav1.GetOptions{})
			if err != nil {
				return restarts, err
			}
			if state.RestartedSinceRequest(fresh) && !execute.NeedsAwait(fresh, c.desired) {
				break
			}
			out, err := d.Executor.AwaitResize(ctx, fresh, c.desired)
			if err != nil {
				return restarts, resizeErr(cfg, d, c, err)
			}
			if out != execute.NeedsRestart {
				break
			}
			if attempt >= maxRestarts {
				return restarts, fmt.Errorf("pvc/%s still needs a filesystem resize after %d pod restarts", c.pvc.Name, maxRestarts)
			}
			pod, err := execute.MountingPod(ctx, d.Client, cfg.Namespace, c.pvc.Name)
			if err != nil {
				return restarts, err
			}
			if pod == nil {
				return restarts, fmt.Errorf("no pod mounts pvc/%s", c.pvc.Name)
			}
			if err := d.Executor.RestartPod(ctx, pod); err != nil {
				return restarts, resizeErr(cfg, d, c, err)
			}
			restarts++
		}
		done = append(done, c)
	}
	for _, c := range done {
		resized(cfg, d, c)
	}
	return restarts, nil
}

func resized(cfg Config, d Deps, c claim) {
	if c.from == nil {
		return
	}
	d.Recorder.Normal(events.PVCRef(cfg.Namespace, c.pvc.Name), ReasonResized,
		fmt.Sprintf("PVC %s resized from %s to %s", c.pvc.Name, c.from.String(), c.desired.String()))
}

func resizeErr(cfg Config, d Deps, c claim, err error) error {
	var inf *execute.ErrResizeInfeasible
	if errors.As(err, &inf) {
		d.Recorder.Warning(events.PVCRef(cfg.Namespace, c.pvc.Name), ReasonInfeasible, inf.Error())
	}
	return err
}
