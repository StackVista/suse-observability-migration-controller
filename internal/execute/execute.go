// Package execute performs the Kubernetes side of a resize: PVC patches,
// waits, pod restarts and StatefulSet orphan-deletes.
package execute

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Outcome is how AwaitResize ended without an error.
type Outcome string

// Done: capacity reached. NeedsRestart: the filesystem resize waits for a pod
// restart. Unattached: no pod mounts the PVC, so it finishes on the next mount.
const (
	Done         Outcome = "Done"
	NeedsRestart Outcome = "NeedsRestart"
	Unattached   Outcome = "Unattached"
)

// Executor is the set of cluster operations a run needs.
type Executor interface {
	Expand(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error
	AwaitResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) (Outcome, error)
	RestartPod(ctx context.Context, pod *corev1.Pod) error
	OrphanDelete(ctx context.Context, sts *appsv1.StatefulSet) error
	DeletePods(ctx context.Context, pvcs []*corev1.PersistentVolumeClaim) error
	AwaitControllerResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error
}
