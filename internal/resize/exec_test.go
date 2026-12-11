package resize_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	"github.com/stackvista/suse-observability-migration-controller/internal/state"
	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type env struct {
	c   *fake.Clientset
	sim *Sim
	clk *clock.Fake
	rec *events.Fake
	out *bytes.Buffer
	d   resize.Deps
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(objs ...runtime.Object) *env {
	c := fake.NewSimpleClientset(objs...)
	clk := clock.NewFake(t0)
	rec := &events.Fake{}
	e := &env{c: c, clk: clk, rec: rec, out: &bytes.Buffer{}}
	e.sim = NewSim(c, clk)
	e.d = resize.Deps{
		Client: c, Planner: plan.Default{},
		Checker: storageclass.NoopChecker{}, Recorder: rec, Out: e.out, Log: quiet(),
		Executor: &execute.K8s{Client: c, Clock: clk, Poll: time.Millisecond, FSRestartAfter: 2 * time.Minute, Recorder: rec, Log: quiet()},
	}
	return e
}

func (e *env) run(ctx context.Context) error {
	return e.runCfg(ctx, resize.Config{Namespace: NS})
}

func (e *env) runCfg(ctx context.Context, cfg resize.Config) error {
	ts, err := target.ConfigMapSource{Client: e.c}.Load(ctx, NS)
	if err != nil {
		return err
	}
	ls, err := live.Snapshot(ctx, e.c, NS, ts)
	if err != nil {
		return err
	}
	return resize.Run(ctx, cfg, e.d, ts, ls)
}

func objs(sts string, replicas int, tmpl, desired string, pods bool) []runtime.Object {
	o := []runtime.Object{
		DesiredCM(sts, desired, "gp3"),
		STS(sts, "data", tmpl, "gp3"),
	}
	for i := 0; i < replicas; i++ {
		o = append(o, PVC("data", sts, i, tmpl))
		if pods {
			o = append(o, Pod(sts, i, "data"))
		}
	}
	return o
}

func writes(c *fake.Clientset, resources ...string) []k8stesting.Action {
	var out []k8stesting.Action
	for _, a := range c.Actions() {
		switch a.GetVerb() {
		case "get", "list", "watch":
			continue
		}
		r := a.GetResource().Resource
		if len(resources) == 0 {
			if r != "leases" && r != "events" {
				out = append(out, a)
			}
			continue
		}
		for _, w := range resources {
			if r == w {
				out = append(out, a)
			}
		}
	}
	return out
}

func idx(l []string, v string) int {
	for i, x := range l {
		if x == v {
			return i
		}
	}
	return -1
}

func getSTS(c *fake.Clientset, name string) (*appsv1.StatefulSet, error) {
	return c.AppsV1().StatefulSets(NS).Get(context.Background(), name, metav1.GetOptions{})
}

func TestT1OnlineGrow(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	var delOpts metav1.DeleteOptions
	e.c.PrependReactor("delete", "statefulsets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		delOpts = a.(k8stesting.DeleteActionImpl).DeleteOptions
		return false, nil, nil
	})
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	p := writes(e.c, "persistentvolumeclaims")
	if len(p) != 1 {
		t.Fatalf("pvc writes = %d", len(p))
	}
	pvc, _ := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), "data-kafka-0", metav1.GetOptions{})
	rs := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if rs.Cmp(Q("60Gi")) != 0 {
		t.Errorf("requests = %s", rs.String())
	}
	if sz, ok := state.GetRequestedSize(pvc); !ok || sz.Cmp(Q("60Gi")) != 0 {
		t.Errorf("requested-size = %v %v", sz, ok)
	}
	if at, ok := state.GetRequestedAt(pvc); !ok || at.Before(t0) {
		t.Errorf("requested-at = %v %v", at, ok)
	}
	if delOpts.PropagationPolicy == nil || *delOpts.PropagationPolicy != metav1.DeletePropagationOrphan ||
		delOpts.Preconditions == nil || delOpts.Preconditions.UID == nil || delOpts.Preconditions.ResourceVersion == nil {
		t.Errorf("delete options = %+v", delOpts)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts still present: %v", err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
	if !contains(e.rec.Reasons(), "VolumeResized") || !contains(e.rec.Reasons(), "StatefulSetOrphaned") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
	if !strings.Contains(e.out.String(), "statefulset/kafka expanded=1 restarted=0 recreated=true") {
		t.Errorf("summary: %s", e.out)
	}
}

func contains(l []string, v string) bool { return idx(l, v) >= 0 }

func TestT2RestartsHighestFirstOneAtATime(t *testing.T) {
	e := newEnv(objs("kafka", 3, "50Gi", "60Gi", true)...)
	e.sim.Tick = 30 * time.Second
	for i := 0; i < 3; i++ {
		e.sim.SetMode("data-kafka-"+string(rune('0'+i)), FSPending)
	}
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	log := e.sim.Events()
	want := []string{"delete:kafka-2", "ready:kafka-2", "delete:kafka-1", "ready:kafka-1", "delete:kafka-0", "ready:kafka-0"}
	got := log
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v", got)
	}
	for i := 0; i < 3; i++ {
		pvc, _ := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), "data-kafka-"+string(rune('0'+i)), metav1.GetOptions{})
		if !state.RestartedSinceRequest(pvc) {
			t.Errorf("pvc %d: restarted-at not after requested-at: %v", i, pvc.Annotations)
		}
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts still present")
	}
	if !contains(e.rec.Reasons(), "PodRestartedForResize") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
	if !strings.Contains(e.out.String(), "expanded=3 restarted=3 recreated=true") {
		t.Errorf("summary: %s", e.out)
	}
}

func TestT3RestartDeduplication(t *testing.T) {
	o := objs("kafka", 1, "60Gi", "60Gi", true)
	pvc := o[2].(*corev1.PersistentVolumeClaim)
	state.SetRequested(pvc, Q("60Gi"), t0.Add(-time.Hour))
	state.SetRestarted(pvc, t0.Add(-time.Minute))
	e := newEnv(o...)
	e.d.Planner = fixedPlanner{plan.Plan{Items: []plan.Item{{
		StatefulSet: "kafka",
		Expand:      []plan.PVCExpand{{Name: pvc.Name, VCT: "data", From: Q("50Gi"), To: Q("60Gi")}},
	}}}}
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: Q("60Gi")}
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
}

type fixedPlanner struct{ p plan.Plan }

func (f fixedPlanner) Plan([]target.Target, live.State) plan.Plan { return f.p }

func TestT4Unattached(t *testing.T) {
	o := objs("kafka", 3, "50Gi", "60Gi", false)
	o = append(o, Pod("kafka", 0, "data"))
	e := newEnv(o...)
	e.sim.SetMode("data-kafka-1", Online)
	e.sim.SetMode("data-kafka-2", FSPending)
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts not orphaned")
	}
}

func twoSTS(mode Mode) *env {
	o := append(objs("a", 1, "50Gi", "60Gi", true), objs("b", 1, "50Gi", "60Gi", true)...)
	e := newEnv(o...)
	e.sim.SetMode("data-a-0", mode)
	return e
}

func assertInfeasible(t *testing.T, e *env, err error, msg string) {
	t.Helper()
	var inf *execute.ErrResizeInfeasible
	if !errors.As(err, &inf) {
		t.Fatalf("err = %v", err)
	}
	if inf.PVC != "data-a-0" || inf.Stage != "controller" || inf.Message != msg {
		t.Errorf("infeasible = %+v", inf)
	}
	for _, n := range []string{"a", "b"} {
		if _, gerr := getSTS(e.c, n); gerr != nil {
			t.Errorf("sts %s deleted: %v", n, gerr)
		}
	}
	for _, a := range writes(e.c) {
		if a.GetResource().Resource == "statefulsets" && a.GetVerb() == "delete" {
			t.Errorf("unexpected delete")
		}
	}
	if !contains(e.rec.Reasons(), "VolumeResizeInfeasible") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestT5T14InfeasibleFailsFast(t *testing.T) {
	e := twoSTS(Infeasible)
	err := e.run(context.Background())
	assertInfeasible(t, e, err, DriverMsg)
}

func TestT6InfeasibleMessageFromEvent(t *testing.T) {
	e := twoSTS(Stuck)
	_, _ = e.c.CoreV1().Events(NS).Create(context.Background(), &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev1", Namespace: NS},
		InvolvedObject: corev1.ObjectReference{Kind: "PersistentVolumeClaim", Name: "data-a-0", Namespace: NS},
		Type:           corev1.EventTypeWarning, Reason: "VolumeResizeFailed", Message: "Resize failed: " + DriverMsg,
	}, metav1.CreateOptions{})
	e.sim.OnPVCGet = func(name string, _ int) {
		if name != "data-a-0" {
			return
		}
		obj, _ := e.c.Tracker().Get(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), NS, name)
		pvc := obj.(*corev1.PersistentVolumeClaim)
		pvc.Status.AllocatedResourceStatuses = map[corev1.ResourceName]corev1.ClaimResourceStatus{
			corev1.ResourceStorage: corev1.PersistentVolumeClaimControllerResizeInfeasible}
		_ = e.c.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims"), pvc, NS)
	}
	err := e.run(context.Background())
	assertInfeasible(t, e, err, "Resize failed: "+DriverMsg)
}

func TestDriverErrorKeepsWaiting(t *testing.T) {
	e := newEnv(objs("a", 1, "50Gi", "60Gi", true)...)
	e.sim.SetMode("data-a-0", DriverError)
	e.sim.OnPVCGet = func(name string, n int) {
		if name == "data-a-0" && n == 4 {
			e.sim.SetMode(name, Online)
		}
	}
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, r := range e.rec.Reasons() {
		if r == "VolumeResizeRetrying" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("VolumeResizeRetrying events = %d, reasons = %v", n, e.rec.Reasons())
	}
	if !contains(e.rec.Reasons(), "VolumeResized") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestT7T8InterruptAndResume(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	e.sim.SetMode("data-kafka-0", Stuck)
	ctx, cancel := context.WithCancel(context.Background())
	e.sim.OnPVCGet = func(_ string, n int) {
		if n == 3 {
			cancel()
		}
	}
	err := e.run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if _, err := getSTS(e.c, "kafka"); err != nil {
		t.Errorf("sts deleted: %v", err)
	}

	e.sim.SetMode("data-kafka-0", Online)
	e.sim.OnPVCGet = nil
	e.c.ClearActions()
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 0 {
		t.Errorf("pvc patches on resume = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Error("sts not orphaned on resume")
	}
}

func TestT9StatefulSetAbsent(t *testing.T) {
	o := objs("kafka", 2, "50Gi", "60Gi", true)
	o = append(o[:1], o[2:]...)
	e := newEnv(o...)
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 2 {
		t.Errorf("pvc patches = %d", n)
	}
	for _, a := range writes(e.c, "statefulsets") {
		t.Errorf("sts write %s", a.GetVerb())
	}
	if !strings.Contains(e.out.String(), "recreated=false") {
		t.Errorf("summary: %s", e.out)
	}
}

func TestT12PreconditionConflict(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	var deletes int
	e.c.PrependReactor("delete", "statefulsets", func(k8stesting.Action) (bool, runtime.Object, error) {
		deletes++
		obj, _ := e.c.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("statefulsets"), NS, "kafka")
		s := obj.(*appsv1.StatefulSet).DeepCopy()
		s.ResourceVersion = "999"
		_ = e.c.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("statefulsets"), s, NS)
		return false, nil, nil
	})
	err := e.run(context.Background())
	if !apierrors.IsConflict(errors.Unwrap(err)) && !apierrors.IsConflict(err) {
		t.Fatalf("err = %v", err)
	}
	if deletes != 1 {
		t.Errorf("delete attempts = %d", deletes)
	}
	if _, err := getSTS(e.c, "kafka"); err != nil {
		t.Errorf("newer sts was deleted: %v", err)
	}
}

func TestT15NoChangeRun(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "50Gi", true)...)
	e.c.ClearActions()
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w := writes(e.c); len(w) != 0 {
		t.Errorf("writes = %d", len(w))
	}
}
