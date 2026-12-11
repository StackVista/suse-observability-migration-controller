package resize_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/stackvista/suse-observability-migration-controller/internal/execute"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	"github.com/stackvista/suse-observability-migration-controller/internal/state"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func twoOnline() *env {
	return newEnv(append(objs("a", 1, "50Gi", "60Gi", true), objs("b", 1, "50Gi", "60Gi", true)...)...)
}

func TestPhasedNoDeleteBeforeAllSettled(t *testing.T) {
	e := twoOnline()
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	lastPatch, firstDelete := -1, -1
	for i, a := range e.c.Actions() {
		switch {
		case a.GetResource().Resource == "persistentvolumeclaims" && a.GetVerb() == "patch":
			lastPatch = i
		case a.GetResource().Resource == "statefulsets" && a.GetVerb() == "delete" && firstDelete < 0:
			firstDelete = i
		}
	}
	if lastPatch < 0 || firstDelete < lastPatch {
		t.Errorf("last pvc patch %d, first sts delete %d", lastPatch, firstDelete)
	}
	for _, n := range []string{"a", "b"} {
		if _, err := getSTS(e.c, n); !apierrors.IsNotFound(err) {
			t.Errorf("sts %s present", n)
		}
	}
}

func TestPhasedLaterSettleFailureKeepsAllStatefulSets(t *testing.T) {
	e := twoOnline()
	e.sim.SetMode("data-b-0", Infeasible)
	err := e.run(context.Background())
	var inf *execute.ErrResizeInfeasible
	if !errors.As(err, &inf) || inf.PVC != "data-b-0" {
		t.Fatalf("err = %v", err)
	}
	for _, n := range []string{"a", "b"} {
		if _, err := getSTS(e.c, n); err != nil {
			t.Errorf("sts %s: %v", n, err)
		}
	}
	for _, a := range writes(e.c, "statefulsets") {
		if a.GetVerb() == "delete" {
			t.Error("unexpected sts delete")
		}
	}
}

func TestPhaseAnnotationRemovedWhenNotRecreated(t *testing.T) {
	o := objs("kafka", 1, "60Gi", "60Gi", true)
	pvc := o[2].(*corev1.PersistentVolumeClaim)
	pvc.Spec.Resources.Requests[corev1.ResourceStorage] = Q("50Gi")
	pvc.Status.Capacity[corev1.ResourceStorage] = Q("50Gi")
	e := newEnv(o...)
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	sts, err := getSTS(e.c, "kafka")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := state.GetPhase(sts); ok {
		t.Errorf("phase annotation left: %v", sts.Annotations)
	}
	if _, ok := sts.Annotations[state.KeyRunID]; ok {
		t.Errorf("run-id left: %v", sts.Annotations)
	}
}

func offlineEnv() *env {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	e.sim.Tick = 30 * time.Second
	e.sim.SetMode("data-kafka-0", Offline)
	e.d.Executor.(*execute.K8s).NoProgressTimeout = 10 * time.Minute
	return e
}

func runOffline(e *env, classes ...string) error {
	return e.runCfg(context.Background(), resize.Config{Namespace: NS, OfflineStorageClasses: classes})
}

func TestOfflineStorageClassResizesStopped(t *testing.T) {
	e := offlineEnv()
	if err := runOffline(e, "other", "gp3"); err != nil {
		t.Fatal(err)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts present: %v", err)
	}
	pods, _ := e.c.CoreV1().Pods(NS).List(context.Background(), metav1.ListOptions{})
	if len(pods.Items) != 0 {
		t.Errorf("pods left: %d", len(pods.Items))
	}
	pvc, _ := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), "data-kafka-0", metav1.GetOptions{})
	if c := pvc.Status.Capacity[corev1.ResourceStorage]; c.Cmp(Q("60Gi")) != 0 {
		t.Errorf("capacity = %s", c.String())
	}
	if !strings.Contains(e.out.String(), "recreated=true offline=true") {
		t.Errorf("summary: %s", e.out)
	}
	for _, r := range e.rec.Reasons() {
		if r == execute.ReasonResizeRetrying {
			t.Error("offline class waited for a driver error")
		}
	}
	deleteSTS, patchPVC := -1, -1
	for i, a := range e.c.Actions() {
		switch {
		case a.GetResource().Resource == "statefulsets" && a.GetVerb() == "delete" && deleteSTS < 0:
			deleteSTS = i
		case a.GetResource().Resource == "persistentvolumeclaims" && a.GetVerb() == "patch" && patchPVC < 0:
			patchPVC = i
		}
	}
	if deleteSTS < 0 || patchPVC < deleteSTS {
		t.Errorf("pvc patched (%d) before the statefulset was deleted (%d)", patchPVC, deleteSTS)
	}
}

func TestUnlistedStorageClassStaysOnline(t *testing.T) {
	e := offlineEnv()
	err := runOffline(e, "other")
	var np *execute.ErrNoProgress
	if !errors.As(err, &np) {
		t.Fatalf("err = %v", err)
	}
	if np.PVC != "data-kafka-0" || !strings.Contains(err.Error(), "offlineStorageClasses") || !strings.Contains(err.Error(), DriverMsg) {
		t.Errorf("message = %q", err)
	}
	if _, err := getSTS(e.c, "kafka"); err != nil {
		t.Errorf("sts deleted: %v", err)
	}
}

func TestOfflineRunsBeforeOnlineRecreate(t *testing.T) {
	o := append(objs("a", 1, "50Gi", "60Gi", true), objs("kafka", 1, "50Gi", "60Gi", true)...)
	o[2].(*corev1.PersistentVolumeClaim).Spec.StorageClassName = Ptr("fast")
	e := newEnv(o...)
	e.sim.Tick = 30 * time.Second
	e.sim.SetMode("data-kafka-0", OfflineStuck)
	e.d.Executor.(*execute.K8s).NoProgressTimeout = 5 * time.Minute
	err := runOffline(e, "gp3")
	var np *execute.ErrNoProgress
	if !errors.As(err, &np) || np.PVC != "data-kafka-0" {
		t.Fatalf("err = %v", err)
	}
	if _, err := getSTS(e.c, "a"); err != nil {
		t.Errorf("online sts deleted after the offline failure: %v", err)
	}
}

func TestNoProgressTimeoutNamesPVC(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	e.sim.Tick = time.Minute
	e.sim.SetMode("data-kafka-0", Stuck)
	e.d.Executor.(*execute.K8s).NoProgressTimeout = 5 * time.Minute
	err := e.run(context.Background())
	var np *execute.ErrNoProgress
	if !errors.As(err, &np) || !strings.Contains(err.Error(), "pvc/data-kafka-0") {
		t.Fatalf("err = %v", err)
	}
	if !contains(e.rec.Reasons(), "VolumeResizeFailed") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestShrinkOnlyRecreatesTemplate(t *testing.T) {
	e := newEnv(objs("kafka", 1, "60Gi", "50Gi", true)...)
	if err := e.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 0 {
		t.Errorf("pvc writes = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Error("sts not recreated")
	}
	if !contains(e.rec.Reasons(), plan.ReasonTemplateSmallerPVC) {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestOrphanDeleteToleratesGenerationBump(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	x := e.d.Executor.(*execute.K8s)
	snap, _ := getSTS(e.c, "kafka")
	bumped := snap.DeepCopy()
	bumped.Generation = 5
	bumped.Spec.Replicas = new(int32)
	_ = e.c.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("statefulsets"), bumped, NS)
	if err := x.OrphanDelete(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Error("sts present")
	}
}

func TestOrphanDeleteRejectsChangedVCTOrUID(t *testing.T) {
	for name, mut := range map[string]func(*appsv1.StatefulSet){
		"vct": func(s *appsv1.StatefulSet) {
			s.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage] = Q("70Gi")
		},
		"uid": func(s *appsv1.StatefulSet) { s.UID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
			snap, _ := getSTS(e.c, "kafka")
			changed := snap.DeepCopy()
			mut(changed)
			_ = e.c.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("statefulsets"), changed, NS)
			err := e.d.Executor.OrphanDelete(context.Background(), snap)
			if !apierrors.IsConflict(err) {
				t.Fatalf("err = %v", err)
			}
			if _, err := getSTS(e.c, "kafka"); err != nil {
				t.Errorf("sts deleted: %v", err)
			}
		})
	}
}
