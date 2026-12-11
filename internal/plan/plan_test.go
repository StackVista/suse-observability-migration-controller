package plan_test

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/plan"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func tgt(size string, sc *string, modes ...corev1.PersistentVolumeAccessMode) []target.Target {
	if len(modes) == 0 {
		modes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	return []target.Target{{StatefulSet: "kafka", VCTs: []target.VCT{{Name: "data", StorageClassName: sc, AccessModes: modes, Storage: Q(size)}}}}
}

func state(sts *appsv1.StatefulSet, pvcs ...*corev1.PersistentVolumeClaim) live.State {
	s := live.State{StatefulSets: map[string]*appsv1.StatefulSet{"kafka": sts}, PVCs: map[string]*corev1.PersistentVolumeClaim{}, PodByPVC: map[string]*corev1.Pod{}}
	for _, p := range pvcs {
		s.PVCs[p.Name] = p
	}
	return s
}

func TestPlan(t *testing.T) {
	gp3 := Ptr("gp3")
	tests := []struct {
		name       string
		targets    []target.Target
		live       live.State
		wantExpand []string
		wantRecr   bool
		wantFail   []string
		wantWarn   []string
		wantNoItem bool
	}{
		{
			name: "grow", targets: tgt("60Gi", gp3),
			live:       state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi"), PVC("data", "kafka", 1, "50Gi")),
			wantExpand: []string{"data-kafka-0", "data-kafka-1"}, wantRecr: true,
		},
		{
			name: "equal is a no-op", targets: tgt("50Gi", gp3),
			live: state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi")), wantNoItem: true,
		},
		{
			name: "shrink only recreates the template", targets: tgt("40Gi", gp3),
			live:     state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi")),
			wantRecr: true, wantWarn: []string{plan.ReasonVolumeLarger, plan.ReasonTemplateSmallerPVC},
		},
		{
			name: "PVC larger, template equal: warn and skip", targets: tgt("50Gi", gp3),
			live:     state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "70Gi")),
			wantWarn: []string{plan.ReasonVolumeLarger}, wantNoItem: true,
		},
		{
			name: "PVC larger, template smaller: recreate without PVC patch", targets: tgt("60Gi", gp3),
			live:     state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "70Gi")),
			wantWarn: []string{plan.ReasonVolumeLarger}, wantRecr: true,
		},
		{
			name: "PVC and template larger than desired: template shrinks, PVC untouched", targets: tgt("50Gi", gp3),
			live:     state(STS("kafka", "data", "60Gi", "gp3"), PVC("data", "kafka", 0, "60Gi")),
			wantRecr: true, wantWarn: []string{plan.ReasonVolumeLarger, plan.ReasonTemplateSmallerPVC},
		},
		{
			name: "storage class change fails", targets: tgt("60Gi", Ptr("io2")),
			live:     state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi")),
			wantFail: []string{plan.ReasonTemplateChange}, wantNoItem: true,
		},
		{
			name: "access mode change fails", targets: tgt("60Gi", gp3, corev1.ReadWriteMany),
			live:     state(STS("kafka", "data", "50Gi", "gp3"), PVC("data", "kafka", 0, "50Gi")),
			wantFail: []string{plan.ReasonTemplateChange}, wantNoItem: true,
		},
		{
			name: "new volumeClaimTemplate fails", targets: tgt("60Gi", gp3),
			live:     state(STS("kafka", "other", "50Gi", "gp3")),
			wantFail: []string{plan.ReasonTemplateChange}, wantNoItem: true,
		},
		{
			name: "STS absent: patch PVCs below desired, no recreate", targets: tgt("60Gi", gp3),
			live:       state(nil, PVC("data", "kafka", 0, "60Gi"), PVC("data", "kafka", 1, "50Gi")),
			wantExpand: []string{"data-kafka-1"},
		},
		{
			name: "STS absent, PVCs done: nothing", targets: tgt("60Gi", gp3),
			live: state(nil, PVC("data", "kafka", 0, "60Gi")), wantNoItem: true,
		},
		{
			name: "ordinals beyond replicas are expanded", targets: tgt("60Gi", gp3),
			live: func() live.State {
				s := STS("kafka", "data", "50Gi", "gp3")
				s.Spec.Replicas = Ptr(int32(1))
				return state(s, PVC("data", "kafka", 0, "50Gi"), PVC("data", "kafka", 3, "50Gi"))
			}(),
			wantExpand: []string{"data-kafka-0", "data-kafka-3"}, wantRecr: true,
		},
		{
			name: "unrelated PVC names are not matched", targets: tgt("60Gi", gp3),
			live: state(STS("kafka", "data", "50Gi", "gp3"),
				PVC("data", "kafka", 0, "50Gi"), PVC("data", "kafka-extra", 0, "50Gi"), PVC("data", "kafka", 1, "50Gi")),
			wantExpand: []string{"data-kafka-0", "data-kafka-1"}, wantRecr: true,
		},
		{
			name: "no storage class on either side", targets: tgt("60Gi", nil),
			live: func() live.State {
				s := STS("kafka", "data", "50Gi", "")
				s.Spec.VolumeClaimTemplates[0].Spec.StorageClassName = nil
				return state(s, PVC("data", "kafka", 0, "50Gi"))
			}(),
			wantExpand: []string{"data-kafka-0"}, wantRecr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := plan.Build(tc.targets, tc.live)
			if tc.wantNoItem {
				if len(p.Items) != 0 {
					t.Fatalf("want no items, got %+v", p.Items)
				}
			} else {
				if len(p.Items) != 1 {
					t.Fatalf("want 1 item, got %+v", p.Items)
				}
				it := p.Items[0]
				var got []string
				for _, e := range it.Expand {
					got = append(got, e.Name)
				}
				if !equal(got, tc.wantExpand) {
					t.Errorf("expand = %v, want %v", got, tc.wantExpand)
				}
				if it.Recreate != tc.wantRecr {
					t.Errorf("recreate = %v, want %v", it.Recreate, tc.wantRecr)
				}
			}
			if got := reasons(p.Failures); !equal(got, tc.wantFail) {
				t.Errorf("failures = %v, want %v", got, tc.wantFail)
			}
			if got := reasons(p.Warnings); !equal(got, tc.wantWarn) {
				t.Errorf("warnings = %v, want %v", got, tc.wantWarn)
			}
		})
	}
}

func reasons(fs []plan.Finding) []string {
	var out []string
	for _, f := range fs {
		out = append(out, f.Reason)
	}
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
