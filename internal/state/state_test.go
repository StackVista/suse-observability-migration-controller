package state_test

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/stackvista/suse-observability-migration-controller/internal/state"
	. "github.com/stackvista/suse-observability-migration-controller/internal/testutil"
)

func TestKeysUsePrefix(t *testing.T) {
	for _, k := range []string{state.KeyPhase, state.KeyDesired, state.KeyRunID, state.KeyRequestedSize, state.KeyRequestedAt, state.KeyRestartedAt} {
		if len(k) <= len(state.Prefix) || k[:len(state.Prefix)] != state.Prefix {
			t.Errorf("%q lacks prefix", k)
		}
	}
	if state.Prefix != "migration-controller.observability.suse.com/" {
		t.Errorf("prefix = %q", state.Prefix)
	}
}

func TestStatefulSetRoundTrip(t *testing.T) {
	sts := &appsv1.StatefulSet{}
	if _, ok := state.GetPhase(sts); ok {
		t.Fatal("phase should be unset")
	}
	state.SetStatefulSet(sts, state.PhaseExpanding, Q("60Gi"), "run-1")
	if p, ok := state.GetPhase(sts); !ok || p != state.PhaseExpanding {
		t.Errorf("phase = %v %v", p, ok)
	}
	if d, ok := state.GetDesired(sts); !ok || d.Cmp(Q("60Gi")) != 0 {
		t.Errorf("desired = %v %v", d, ok)
	}
	if state.GetRunID(sts) != "run-1" {
		t.Errorf("run id")
	}
}

func TestPVCTimes(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{}
	req := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if state.RestartedSinceRequest(pvc) {
		t.Fatal("unset must be false")
	}
	state.SetRequested(pvc, Q("60Gi"), req)
	if got, ok := state.GetRequestedAt(pvc); !ok || !got.Equal(req) {
		t.Errorf("requested-at = %v", got)
	}
	if s, ok := state.GetRequestedSize(pvc); !ok || s.Cmp(Q("60Gi")) != 0 {
		t.Errorf("requested-size = %v", s)
	}
	if state.RestartedSinceRequest(pvc) {
		t.Error("no restart yet")
	}
	state.SetRestarted(pvc, req.Add(-time.Minute))
	if state.RestartedSinceRequest(pvc) {
		t.Error("restart before request must not count")
	}
	state.SetRestarted(pvc, req.Add(time.Minute))
	if !state.RestartedSinceRequest(pvc) {
		t.Error("restart after request must count")
	}
}

func TestMalformedValuesAreIgnored(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{}
	pvc.Annotations = map[string]string{state.KeyRequestedAt: "yesterday", state.KeyRequestedSize: "lots"}
	if _, ok := state.GetRequestedAt(pvc); ok {
		t.Error("bad time accepted")
	}
	if _, ok := state.GetRequestedSize(pvc); ok {
		t.Error("bad size accepted")
	}
}
