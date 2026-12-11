package statefulsets_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/stackvista/suse-observability-migration-controller/internal/apply"
	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	"github.com/stackvista/suse-observability-migration-controller/internal/statefulsets"
	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

const protocolEnv = "KAFKA_CFG_INTER_BROKER_PROTOCOL_VERSION"

var gvrSTS = appsv1.SchemeGroupVersion.WithResource("statefulsets")

type env struct {
	c    *fake.Clientset
	sim  *Sim
	rec  *events.Fake
	step *statefulsets.Step
	// notReadyGets makes that many StatefulSet gets report an unfinished rollout.
	notReadyGets atomic.Int32
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(t *testing.T) *env {
	t.Helper()
	c := fake.NewClientset()
	clk := clock.NewFake(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	rec := &events.Fake{}
	e := &env{c: c, rec: rec, sim: NewSim(c, clk)}
	c.PrependReactor("get", "statefulsets", e.getSTS)
	e.step = &statefulsets.Step{
		Namespace: NS, Client: c, Targets: target.ConfigMapSource{Client: c}, Recorder: rec,
		Poll: time.Millisecond, Log: quiet(), ResizeCfg: resize.Config{Namespace: NS},
		Resize: resize.Deps{
			Client: c, Planner: plan.Default{}, Checker: storageclass.NoopChecker{}, Recorder: rec, Log: quiet(),
			Executor: &execute.K8s{Client: c, Clock: clk, Poll: time.Millisecond, FSRestartAfter: 2 * time.Minute, Recorder: rec, Log: quiet()},
		},
	}
	return e
}

// getSTS fills in the status the StatefulSet controller would report.
func (e *env) getSTS(a k8stesting.Action) (bool, runtime.Object, error) {
	g := a.(k8stesting.GetAction)
	obj, err := e.c.Tracker().Get(gvrSTS, g.GetNamespace(), g.GetName())
	if err != nil {
		return true, nil, err
	}
	s := obj.(*appsv1.StatefulSet).DeepCopy()
	n := int32(1)
	if s.Spec.Replicas != nil {
		n = *s.Spec.Replicas
	}
	s.Status = appsv1.StatefulSetStatus{ObservedGeneration: s.Generation, Replicas: n, ReadyReplicas: n, UpdatedReplicas: n,
		CurrentRevision: "r1", UpdateRevision: "r1"}
	if e.notReadyGets.Add(-1) >= 0 {
		s.Status.ReadyReplicas = 0
	}
	return true, s, nil
}

// owned creates the ConfigMap and the StatefulSet the controller made from it
// at size, with PVCs and pods, then changes the ConfigMap to desired.
func (e *env) owned(t *testing.T, name, size, desired string, replicas int) {
	t.Helper()
	ctx := context.Background()
	cm := DesiredCM(name, size, "gp3")
	tg, err := target.Parse(cm)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := apply.Apply(ctx, e.c, apply.Desired(tg, nil, nil), nil); err != nil {
		t.Fatal(err)
	}
	if desired != size {
		cm = DesiredCM(name, desired, "gp3")
	}
	if _, err := e.c.CoreV1().ConfigMaps(NS).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < replicas; i++ {
		e.add(t, PVC("data", name, i, size), Pod(name, i, "data"))
	}
	e.c.ClearActions()
}

func (e *env) add(t *testing.T, objs ...runtime.Object) {
	t.Helper()
	for _, o := range objs {
		if err := e.c.Tracker().Add(o); err != nil {
			t.Fatal(err)
		}
	}
}

func (e *env) sts(t *testing.T, name string) *appsv1.StatefulSet {
	t.Helper()
	s, err := e.c.AppsV1().StatefulSets(NS).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (e *env) pvc(t *testing.T, name string) *corev1.PersistentVolumeClaim {
	t.Helper()
	p, err := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func writes(c *fake.Clientset, resource string) []k8stesting.Action {
	var out []k8stesting.Action
	for _, a := range c.Actions() {
		switch a.GetVerb() {
		case "get", "list", "watch":
			continue
		}
		if r := a.GetResource().Resource; r == resource || resource == "" && r != "events" && r != "leases" {
			out = append(out, a)
		}
	}
	return out
}

func storage(s *appsv1.StatefulSet) string {
	q := s.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]
	return q.String()
}

func has(l []string, v string) bool {
	for _, x := range l {
		if x == v {
			return true
		}
	}
	return false
}

func TestMissingStatefulSetIsCreatedOwned(t *testing.T) {
	e := newEnv(t)
	e.add(t, DesiredCM("kafka", "50Gi", "gp3"))
	if err := e.step.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	s := e.sts(t, "kafka")
	if !statefulsets.Owned(s, target.Target{ConfigMap: "kafka-desired-spec", ConfigMapUID: "uid-cm-kafka"}) {
		t.Errorf("owner = %+v", s.OwnerReferences)
	}
	if !has(e.rec.Reasons(), statefulsets.ReasonCreated) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

// Criterion 3.
func TestSizeIncreaseExpandsPVCsAndRecreatesTemplate(t *testing.T) {
	e := newEnv(t)
	e.owned(t, "kafka", "50Gi", "60Gi", 2)
	old := e.sts(t, "kafka")
	old.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: protocolEnv, Value: "3.6"}}
	if _, err := e.c.AppsV1().StatefulSets(NS).Update(context.Background(), old, metav1.UpdateOptions{FieldManager: "kafkaup-operator"}); err != nil {
		t.Fatal(err)
	}
	e.c.ClearActions()
	if err := e.step.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		name := "data-kafka-" + string(rune('0'+i))
		if q := e.pvc(t, name).Spec.Resources.Requests[corev1.ResourceStorage]; q.Cmp(Q("60Gi")) != 0 {
			t.Errorf("%s requests %s", name, q.String())
		}
	}
	s := e.sts(t, "kafka")
	if storage(s) != "60Gi" {
		t.Errorf("template = %s", storage(s))
	}
	if env := s.Spec.Template.Spec.Containers[0].Env; len(env) != 1 || env[0].Value != "3.6" {
		t.Errorf("kafka protocol env not carried over: %+v", env)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
}

// Criterion 4.
func TestSizeDecreaseOnlyChangesTemplate(t *testing.T) {
	e := newEnv(t)
	e.owned(t, "kafka", "60Gi", "50Gi", 1)
	if err := e.step.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if storage(e.sts(t, "kafka")) != "50Gi" {
		t.Errorf("template = %s", storage(e.sts(t, "kafka")))
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 0 {
		t.Errorf("pvc writes = %d", n)
	}
	if !has(e.rec.Reasons(), plan.ReasonTemplateSmallerPVC) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

// Criterion 4.
func TestStorageClassOrAccessModeChangeIsRefused(t *testing.T) {
	for name, edit := range map[string]func(string) string{
		"storage class": func(m string) string { return strings.Replace(m, "storageClassName: gp3", "storageClassName: io2", 1) },
		"access mode":   func(m string) string { return strings.Replace(m, "[ReadWriteOnce]", "[ReadWriteMany]", 1) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.owned(t, "kafka", "50Gi", "50Gi", 1)
			cm, _ := e.c.CoreV1().ConfigMaps(NS).Get(context.Background(), "kafka-desired-spec", metav1.GetOptions{})
			cm.Data["statefulset.yaml"] = edit(cm.Data["statefulset.yaml"])
			_, _ = e.c.CoreV1().ConfigMaps(NS).Update(context.Background(), cm, metav1.UpdateOptions{})
			e.c.ClearActions()
			err := e.step.Run(context.Background())
			if !errors.Is(err, resize.ErrPreflight) {
				t.Fatalf("err = %v", err)
			}
			if w := writes(e.c, ""); len(w) != 0 {
				t.Errorf("writes = %v", w)
			}
			if !has(e.rec.Reasons(), plan.ReasonTemplateChange) {
				t.Errorf("reasons = %v", e.rec.Reasons())
			}
		})
	}
}

// Criterion 5.
func TestInterruptedPassConvergesOnRestart(t *testing.T) {
	t.Run("while settling", func(t *testing.T) {
		e := newEnv(t)
		e.owned(t, "kafka", "50Gi", "60Gi", 1)
		e.sim.SetMode("data-kafka-0", Stuck)
		ctx, cancel := context.WithCancel(context.Background())
		e.sim.OnPVCGet = func(_ string, n int) {
			if n == 3 {
				cancel()
			}
		}
		if err := e.step.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
		if storage(e.sts(t, "kafka")) != "50Gi" {
			t.Fatal("template changed before the resize settled")
		}
		e.sim.SetMode("data-kafka-0", Online)
		e.sim.OnPVCGet = nil
		if err := e.step.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if storage(e.sts(t, "kafka")) != "60Gi" {
			t.Errorf("template = %s", storage(e.sts(t, "kafka")))
		}
	})
	t.Run("between orphan-delete and create", func(t *testing.T) {
		e := newEnv(t)
		e.owned(t, "kafka", "50Gi", "60Gi", 1)
		var deleted, failed atomic.Bool
		e.c.PrependReactor("delete", "statefulsets", func(k8stesting.Action) (bool, runtime.Object, error) {
			deleted.Store(true)
			return false, nil, nil
		})
		e.c.PrependReactor("patch", "statefulsets", func(k8stesting.Action) (bool, runtime.Object, error) {
			if deleted.Load() && failed.CompareAndSwap(false, true) {
				return true, nil, errors.New("pod terminated")
			}
			return false, nil, nil
		})
		if err := e.step.Run(context.Background()); err == nil {
			t.Fatal("expected interruption")
		}
		if _, err := e.c.AppsV1().StatefulSets(NS).Get(context.Background(), "kafka", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("sts present: %v", err)
		}
		if err := e.step.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if s := e.sts(t, "kafka"); storage(s) != "60Gi" || len(s.OwnerReferences) != 1 {
			t.Errorf("sts = %s %+v", storage(s), s.OwnerReferences)
		}
	})
}

// Criterion 6.
func TestRestoreLockPausesAllWrites(t *testing.T) {
	for _, kind := range []string{"Deployment", "StatefulSet"} {
		t.Run(kind, func(t *testing.T) {
			e := newEnv(t)
			e.add(t, DesiredCM("kafka", "50Gi", "gp3"))
			meta := metav1.ObjectMeta{Name: "server", Namespace: NS, Annotations: map[string]string{statefulsets.RestoreAnnotation: "stackgraph"}}
			if kind == "Deployment" {
				e.add(t, &appsv1.Deployment{ObjectMeta: meta})
			} else {
				e.add(t, &appsv1.StatefulSet{ObjectMeta: meta})
			}
			err := e.step.Run(context.Background())
			if !errors.Is(err, statefulsets.ErrRestoreLock) {
				t.Fatalf("err = %v", err)
			}
			if w := writes(e.c, ""); len(w) != 0 {
				t.Errorf("writes = %v", w)
			}
			if !has(e.rec.Reasons(), statefulsets.ReasonRestoreLock) {
				t.Errorf("reasons = %v", e.rec.Reasons())
			}
		})
	}
}

// Criterion 7.
func TestReplicasFromSTSBackupTakenOverOtherConflictsReported(t *testing.T) {
	e := newEnv(t)
	e.owned(t, "kafka", "50Gi", "50Gi", 1)
	e.owned(t, "zookeeper", "50Gi", "50Gi", 1)
	k := e.sts(t, "kafka")
	k.Spec.Replicas = Ptr(int32(0))
	if _, err := e.c.AppsV1().StatefulSets(NS).Update(context.Background(), k, metav1.UpdateOptions{FieldManager: "sts-backup"}); err != nil {
		t.Fatal(err)
	}
	z := e.sts(t, "zookeeper")
	z.Spec.Template.Spec.Containers[0].Image = "example.com/hand-edit:2"
	if _, err := e.c.AppsV1().StatefulSets(NS).Update(context.Background(), z, metav1.UpdateOptions{FieldManager: "kubectl-edit"}); err != nil {
		t.Fatal(err)
	}
	err := e.step.Run(context.Background())
	if !errors.Is(err, statefulsets.ErrConflict) || !strings.Contains(err.Error(), "zookeeper") || strings.Contains(err.Error(), "statefulset kafka") {
		t.Fatalf("err = %v", err)
	}
	if r := *e.sts(t, "kafka").Spec.Replicas; r != 1 {
		t.Errorf("kafka replicas = %d", r)
	}
	if img := e.sts(t, "zookeeper").Spec.Template.Spec.Containers[0].Image; img != "example.com/hand-edit:2" {
		t.Errorf("hand edit overwritten: %s", img)
	}
	if !has(e.rec.Reasons(), statefulsets.ReasonConflict) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestUnownedStatefulSetIsNotTouched(t *testing.T) {
	e := newEnv(t)
	e.add(t, DesiredCM("kafka", "60Gi", "gp3"), STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"))
	err := e.step.Run(context.Background())
	if !errors.Is(err, statefulsets.ErrNotOwned) {
		t.Fatalf("err = %v", err)
	}
	if w := writes(e.c, ""); len(w) != 0 {
		t.Errorf("writes = %v", w)
	}
	if !has(e.rec.Reasons(), statefulsets.ReasonNotOwned) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

type releaser struct{ c *fake.Clientset }

func (r releaser) Release(ctx context.Context, t target.Target, live *appsv1.StatefulSet) error {
	return r.c.AppsV1().StatefulSets(NS).Delete(ctx, live.Name, metav1.DeleteOptions{})
}

func TestHandoverSeamRecreatesReleasedStatefulSet(t *testing.T) {
	e := newEnv(t)
	e.add(t, DesiredCM("kafka", "50Gi", "gp3"), STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"))
	e.step.Handover = releaser{e.c}
	if err := e.step.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := e.sts(t, "kafka"); len(s.OwnerReferences) != 1 {
		t.Errorf("owner = %+v", s.OwnerReferences)
	}
}

func TestWaitsForRollout(t *testing.T) {
	e := newEnv(t)
	e.owned(t, "kafka", "50Gi", "50Gi", 1)
	e.notReadyGets.Store(1 << 20)
	done := make(chan error, 1)
	go func() { done <- e.step.Run(context.Background()) }()
	select {
	case err := <-done:
		t.Fatalf("returned before the rollout: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	e.notReadyGets.Store(0)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not finish after the rollout")
	}
	if !has(e.rec.Reasons(), statefulsets.ReasonRollout) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestRolledOut(t *testing.T) {
	base := func() *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Spec:       appsv1.StatefulSetSpec{Replicas: Ptr(int32(3))},
			Status: appsv1.StatefulSetStatus{ObservedGeneration: 2, Replicas: 3, ReadyReplicas: 3, UpdatedReplicas: 3,
				CurrentRevision: "a", UpdateRevision: "a"},
		}
	}
	for name, tc := range map[string]struct {
		mut  func(*appsv1.StatefulSet)
		want bool
	}{
		"rolled out":           {func(*appsv1.StatefulSet) {}, true},
		"stale generation":     {func(s *appsv1.StatefulSet) { s.Status.ObservedGeneration = 1 }, false},
		"not ready":            {func(s *appsv1.StatefulSet) { s.Status.ReadyReplicas = 2 }, false},
		"old pod terminating":  {func(s *appsv1.StatefulSet) { s.Status.Replicas = 4 }, false},
		"revision in progress": {func(s *appsv1.StatefulSet) { s.Status.UpdateRevision = "b" }, false},
		"on delete ignores revision": {func(s *appsv1.StatefulSet) {
			s.Spec.UpdateStrategy.Type = appsv1.OnDeleteStatefulSetStrategyType
			s.Status.UpdateRevision = "b"
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			s := base()
			tc.mut(s)
			if got := statefulsets.RolledOut(s); got != tc.want {
				t.Errorf("RolledOut = %v", got)
			}
		})
	}
}
