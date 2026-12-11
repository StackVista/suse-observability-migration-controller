package preflight_test

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/preflight"
	"github.com/stackvista/suse-observability-migration-controller/internal/storageclass"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

type scStub struct {
	v     storageclass.Verdict
	calls int
}

func (s *scStub) Expandable(context.Context, string) (storageclass.Verdict, error) {
	s.calls++
	return s.v, nil
}

func targets(size string) []target.Target {
	return []target.Target{{StatefulSet: "kafka", VCTs: []target.VCT{{
		Name: "data", StorageClassName: Ptr("gp3"),
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, Storage: Q(size)}}}}
}

func snapshot(t *testing.T, c *fake.Clientset, ts []target.Target) live.State {
	t.Helper()
	ls, err := live.Snapshot(context.Background(), c, NS, ts)
	if err != nil {
		t.Fatal(err)
	}
	return ls
}

func run(t *testing.T, ts []target.Target, sc storageclass.Checker, objs ...interface{}) ([]plan.Finding, *fake.Clientset) {
	t.Helper()
	c := fake.NewSimpleClientset()
	for _, o := range objs {
		switch v := o.(type) {
		case *appsv1.StatefulSet:
			_, _ = c.AppsV1().StatefulSets(NS).Create(context.Background(), v, metaCreate)
		case *corev1.PersistentVolumeClaim:
			_, _ = c.CoreV1().PersistentVolumeClaims(NS).Create(context.Background(), v, metaCreate)
		}
	}
	c.ClearActions()
	ls := snapshot(t, c, ts)
	p := plan.Build(ts, ls)
	f, err := preflight.Check(context.Background(), p, ts, ls, sc)
	if err != nil {
		t.Fatal(err)
	}
	return f, c
}

func TestPreflight(t *testing.T) {
	t.Run("clean grow passes", func(t *testing.T) {
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"))
		if len(f) != 0 {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("plan failures are carried through", func(t *testing.T) {
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "io2"), PVC("data", "kafka", 0, "50Gi"))
		if len(f) != 1 || f[0].Reason != plan.ReasonTemplateChange {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("unbound PVC fails", func(t *testing.T) {
		pvc := PVC("data", "kafka", 0, "50Gi")
		pvc.Status.Phase = corev1.ClaimPending
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "gp3"), pvc)
		if len(f) != 1 || f[0].Reason != preflight.ReasonNotBound {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("infeasible resize fails", func(t *testing.T) {
		pvc := PVC("data", "kafka", 0, "50Gi")
		pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
			Type: corev1.PersistentVolumeClaimControllerResizeError, Status: corev1.ConditionTrue, Message: "boom"}}
		pvc.Status.AllocatedResourceStatuses = map[corev1.ResourceName]corev1.ClaimResourceStatus{
			corev1.ResourceStorage: corev1.PersistentVolumeClaimControllerResizeInfeasible}
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "gp3"), pvc)
		if len(f) != 1 || f[0].Reason != preflight.ReasonInfeasible || !strings.Contains(f[0].Message, "boom") {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("node infeasible fails", func(t *testing.T) {
		pvc := PVC("data", "kafka", 0, "50Gi")
		pvc.Status.AllocatedResourceStatuses = map[corev1.ResourceName]corev1.ClaimResourceStatus{
			corev1.ResourceStorage: corev1.PersistentVolumeClaimNodeResizeInfeasible}
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "gp3"), pvc)
		if len(f) != 1 || f[0].Reason != preflight.ReasonInfeasible || !strings.Contains(f[0].Message, "node resize infeasible") {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("other resize error does not fail", func(t *testing.T) {
		pvc := PVC("data", "kafka", 0, "50Gi")
		pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{
			Type: corev1.PersistentVolumeClaimControllerResizeError, Status: corev1.ConditionTrue, Message: "boom"}}
		f, _ := run(t, targets("60Gi"), storageclass.NoopChecker{}, STS("kafka", "data", "50Gi", "gp3"), pvc)
		if len(f) != 0 {
			t.Fatalf("failures: %+v", f)
		}
	})
	t.Run("storage class says no", func(t *testing.T) {
		stub := &scStub{v: storageclass.No}
		f, _ := run(t, targets("60Gi"), stub, STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"), PVC("data", "kafka", 1, "50Gi"))
		if len(f) != 2 || f[0].Reason != preflight.ReasonNotExpandable {
			t.Fatalf("failures: %+v", f)
		}
		if stub.calls != 1 {
			t.Errorf("storage class should be checked once, got %d", stub.calls)
		}
	})
	t.Run("storage class unknown passes", func(t *testing.T) {
		f, _ := run(t, targets("60Gi"), &scStub{v: storageclass.Unknown}, STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"))
		if len(f) != 0 {
			t.Fatalf("failures: %+v", f)
		}
	})
}

func TestPreflightMakesNoWrites(t *testing.T) {
	cases := map[string][]interface{}{
		"failing": {STS("kafka", "data", "50Gi", "gp3"), unbound()},
		"passing": {STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi")},
	}
	for name, objs := range cases {
		t.Run(name, func(t *testing.T) {
			_, c := run(t, targets("60Gi"), &scStub{v: storageclass.Yes}, objs...)
			if len(c.Actions()) == 0 {
				t.Fatal("expected read actions to be recorded")
			}
			for _, a := range c.Actions() {
				if a.GetVerb() != "get" && a.GetVerb() != "list" {
					t.Errorf("non-read action %s %s", a.GetVerb(), a.GetResource().Resource)
				}
			}
		})
	}
}

func unbound() *corev1.PersistentVolumeClaim {
	p := PVC("data", "kafka", 0, "50Gi")
	p.Status.Phase = corev1.ClaimPending
	return p
}
