package execute

import (
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
)

// ErrNoProgress reports a PVC whose status did not change while its resize was pending.
type ErrNoProgress struct {
	PVC     string
	Idle    time.Duration
	Message string
}

func (e *ErrNoProgress) Error() string {
	msg := fmt.Sprintf("pvc/%s: no resize progress for %s", e.PVC, e.Idle.Round(time.Second))
	if e.Message != "" {
		msg += fmt.Sprintf(" (last driver message: %s)", e.Message)
	}
	return msg + "; likely causes: no volume resizer is acting on the PVC, the driver cannot expand this volume," +
		" or the driver only expands detached volumes (list its StorageClass in offlineStorageClasses)"
}

type progress struct {
	clock clock.Clock
	sig   string
	since time.Time
}

func (p *progress) observe(pvc *corev1.PersistentVolumeClaim) {
	if s := signature(pvc); p.since.IsZero() || s != p.sig {
		p.sig, p.since = s, p.clock.Now()
	}
}

func (p *progress) idle() time.Duration { return p.clock.Now().Sub(p.since) }

func signature(pvc *corev1.PersistentVolumeClaim) string {
	c := storageOf(pvc.Status.Capacity)
	parts := []string{"cap=" + c.String()}
	for _, cond := range pvc.Status.Conditions {
		parts = append(parts, "cond="+string(cond.Type)+":"+cond.Message)
	}
	sort.Strings(parts[1:])
	for r, st := range pvc.Status.AllocatedResourceStatuses {
		parts = append(parts, "alloc="+string(r)+":"+string(st))
	}
	sort.Strings(parts)
	return strings.Join(parts, "|")
}
