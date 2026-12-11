package execute

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/state"
)

// DefaultPoll is the wait interval when K8s.Poll is unset; the Reason constants
// are the Event reasons the executor records.
const (
	DefaultPoll = 5 * time.Second

	// FieldManager names the controller's non-apply writes, so they are never
	// mistaken for the server-side apply manager.
	FieldManager = "migration-controller-resize"

	ReasonPodRestarted     = "PodRestartedForResize"
	ReasonSTSOrphaned      = "StatefulSetOrphaned"
	ReasonResizeRetrying   = "VolumeResizeRetrying"
	ReasonReplicasNotReady = "ReplicasNotReady"
	conditionNodeResizeNP  = corev1.PersistentVolumeClaimConditionType("NodeResizePending")
)

// K8s implements Executor against the API server.
type K8s struct {
	Client         kubernetes.Interface
	Clock          clock.Clock
	Poll           time.Duration
	FSRestartAfter time.Duration
	// NoProgressTimeout fails a wait whose PVC status stops changing; 0 disables it.
	NoProgressTimeout time.Duration
	Recorder          events.Recorder
	Log               *slog.Logger
}

func (k *K8s) poll() time.Duration {
	if k.Poll <= 0 {
		return DefaultPoll
	}
	return k.Poll
}

func (k *K8s) sleep(ctx context.Context) error {
	t := time.NewTimer(k.poll())
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Expand patches the PVC storage request and records when it was requested.
// A request already at or above size is left alone.
func (k *K8s) Expand(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error {
	if cur := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; cur.Cmp(size) >= 0 {
		return nil
	}
	meta := &metav1.ObjectMeta{}
	state.SetRequested(meta, size, k.Clock.Now())
	body, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": meta.Annotations},
		"spec":     map[string]any{"resources": map[string]any{"requests": map[string]string{"storage": size.String()}}},
	})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType, body, metav1.PatchOptions{FieldManager: FieldManager})
	if err != nil {
		return fmt.Errorf("expand pvc %s: %w", pvc.Name, err)
	}
	k.Log.Info("pvc expansion requested", "pvc", pvc.Name, "size", size.String())
	return nil
}

func storageOf(l corev1.ResourceList) resource.Quantity { return l[corev1.ResourceStorage] }

func fsPending(pvc *corev1.PersistentVolumeClaim) (metav1.Time, bool) {
	for _, c := range pvc.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimFileSystemResizePending || c.Type == conditionNodeResizeNP {
			return c.LastTransitionTime, true
		}
	}
	if pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] == corev1.PersistentVolumeClaimNodeResizePending {
		return metav1.Time{}, true
	}
	return metav1.Time{}, false
}

func anyResizeActivity(pvc *corev1.PersistentVolumeClaim) bool {
	for _, c := range pvc.Status.Conditions {
		switch c.Type {
		case corev1.PersistentVolumeClaimResizing, corev1.PersistentVolumeClaimFileSystemResizePending,
			conditionNodeResizeNP, corev1.PersistentVolumeClaimControllerResizeError, corev1.PersistentVolumeClaimNodeResizeError:
			return true
		}
	}
	_, set := pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage]
	return set
}

// NeedsAwait reports whether the PVC still has an unfinished resize to size.
func NeedsAwait(pvc *corev1.PersistentVolumeClaim, size resource.Quantity) bool {
	c := storageOf(pvc.Status.Capacity)
	return c.Cmp(size) < 0 || anyResizeActivity(pvc)
}

func (k *K8s) infeasible(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*ErrResizeInfeasible, error) {
	stage, ok := InfeasibleStage(pvc)
	if !ok {
		return nil, nil
	}
	msg := ResizeErrorMessage(pvc)
	if msg == "" {
		evs, err := k.Client.CoreV1().Events(pvc.Namespace).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + pvc.Name})
		if err != nil {
			return nil, fmt.Errorf("list events for pvc %s: %w", pvc.Name, err)
		}
		reqAt, _ := state.GetRequestedAt(pvc)
		for _, e := range evs.Items {
			if e.InvolvedObject.Name != pvc.Name || e.Type != corev1.EventTypeWarning {
				continue
			}
			if t := eventTime(e); !t.IsZero() && t.Before(reqAt) {
				continue
			}
			msg = strings.TrimSpace(e.Message)
		}
	}
	if msg == "" {
		msg = string(pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage])
	}
	return &ErrResizeInfeasible{PVC: pvc.Name, Stage: stage, Message: msg}, nil
}

func eventTime(e corev1.Event) time.Time {
	switch {
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	}
	return e.CreationTimestamp.Time
}

func mounts(p *corev1.Pod, claim string) bool {
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return false
	}
	for _, v := range p.Spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			return true
		}
	}
	return false
}

// MountingPod returns a running or pending pod that mounts claim, or nil.
func MountingPod(ctx context.Context, c kubernetes.Interface, ns, claim string) (*corev1.Pod, error) {
	pods, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	for i := range pods.Items {
		if mounts(&pods.Items[i], claim) {
			return &pods.Items[i], nil
		}
	}
	return nil, nil
}

// AwaitResize waits until the PVC reaches size, needs a pod restart, or has no
// pod to finish the filesystem resize.
func (k *K8s) AwaitResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) (Outcome, error) {
	seen := map[corev1.PersistentVolumeClaimConditionType]time.Time{}
	lastErr := ""
	prog := &progress{clock: k.Clock}
	defer func() {
		if lastErr != "" && ctx.Err() != nil {
			k.Log.Warn("stopped while the driver still rejects the resize", "pvc", pvc.Name, "message", lastErr)
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		cur, err := k.Client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get pvc %s: %w", pvc.Name, err)
		}
		if inf, err := k.infeasible(ctx, cur); err != nil {
			return "", err
		} else if inf != nil {
			return "", inf
		}
		if msg := ResizeErrorMessage(cur); msg != "" && msg != lastErr {
			lastErr = msg
			k.Log.Warn("driver rejected the resize, waiting for retry", "pvc", cur.Name, "message", msg)
			k.Recorder.Warning(events.PVCRef(cur.Namespace, cur.Name), ReasonResizeRetrying, msg)
		}
		if !NeedsAwait(cur, size) {
			return Done, nil
		}

		ltt, pending := fsPending(cur)
		pod, err := MountingPod(ctx, k.Client, cur.Namespace, cur.Name)
		if err != nil {
			return "", err
		}
		switch {
		case pod == nil && pending:
			return Unattached, nil
		case pod != nil && pending:
			since := ltt.Time
			if since.IsZero() {
				if _, ok := seen[conditionNodeResizeNP]; !ok {
					seen[conditionNodeResizeNP] = k.Clock.Now()
				}
				since = seen[conditionNodeResizeNP]
			}
			if at, ok := state.GetRestartedAt(cur); ok && at.After(since) {
				since = at
			}
			if k.Clock.Now().Sub(since) >= k.FSRestartAfter {
				return NeedsRestart, nil
			}
		}
		if err := k.checkProgress(prog, cur, size, lastErr); err != nil {
			return "", err
		}
		if err := k.sleep(ctx); err != nil {
			return "", err
		}
	}
}

// AwaitControllerResize waits until the controller-side resize is done:
// capacity reached, or only the node-side filesystem resize is pending.
func (k *K8s) AwaitControllerResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error {
	prog := &progress{clock: k.Clock}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cur, err := k.Client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get pvc %s: %w", pvc.Name, err)
		}
		if inf, err := k.infeasible(ctx, cur); err != nil {
			return err
		} else if inf != nil {
			return inf
		}
		if c := storageOf(cur.Status.Capacity); c.Cmp(size) >= 0 {
			return nil
		}
		if _, pending := fsPending(cur); pending {
			return nil
		}
		if err := k.checkProgress(prog, cur, size, ""); err != nil {
			return err
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
}

func (k *K8s) checkProgress(p *progress, pvc *corev1.PersistentVolumeClaim, size resource.Quantity, lastErr string) error {
	p.observe(pvc)
	if k.NoProgressTimeout <= 0 {
		return nil
	}
	if c := storageOf(pvc.Status.Capacity); c.Cmp(size) >= 0 {
		return nil
	}
	if idle := p.idle(); idle >= k.NoProgressTimeout {
		msg := ResizeErrorMessage(pvc)
		if msg == "" {
			msg = lastErr
		}
		return &ErrNoProgress{PVC: pvc.Name, Idle: idle, Message: msg}
	}
	return nil
}

// DeletePods deletes every pod that mounts one of pvcs and waits until none is
// left. The owning StatefulSet must already be orphan-deleted, or it recreates them.
func (k *K8s) DeletePods(ctx context.Context, pvcs []*corev1.PersistentVolumeClaim) error {
	for {
		left := 0
		for _, pvc := range pvcs {
			pod, err := MountingPod(ctx, k.Client, pvc.Namespace, pvc.Name)
			if err != nil {
				return err
			}
			if pod == nil {
				continue
			}
			left++
			if pod.DeletionTimestamp != nil {
				continue
			}
			uid := pod.UID
			err = k.Client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
			if err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("delete pod %s: %w", pod.Name, err)
			}
			k.Log.Info("pod deleted for offline resize", "pod", pod.Name, "pvc", pvc.Name)
		}
		if left == 0 {
			return nil
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
}

// RestartPod deletes the pod once its StatefulSet is fully ready and waits for
// the replacement to be Ready.
func (k *K8s) RestartPod(ctx context.Context, pod *corev1.Pod) error {
	if err := k.awaitSiblingsReady(ctx, pod); err != nil {
		return err
	}
	pods := k.Client.CoreV1().Pods(pod.Namespace)
	uid := pod.UID
	err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete pod %s: %w", pod.Name, err)
	}
	k.Log.Info("pod deleted for filesystem resize", "pod", pod.Name)
	for {
		np, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
		switch {
		case err == nil && np.UID != uid && podReady(np):
			return k.markRestarted(ctx, np)
		case err != nil && !apierrors.IsNotFound(err):
			return fmt.Errorf("get pod %s: %w", pod.Name, err)
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
}

// awaitSiblingsReady blocks until the pod's StatefulSet has all replicas Ready,
// so a restart never takes down a second replica. Skipped without a StatefulSet.
// Bounded by NoProgressTimeout when set.
func (k *K8s) awaitSiblingsReady(ctx context.Context, pod *corev1.Pod) error {
	owner := ""
	for _, o := range pod.OwnerReferences {
		if o.Kind == "StatefulSet" {
			owner = o.Name
		}
	}
	if owner == "" {
		return nil
	}
	var since time.Time
	for {
		sts, err := k.Client.AppsV1().StatefulSets(pod.Namespace).Get(ctx, owner, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("get statefulset %s: %w", owner, err)
		}
		want := int32(1)
		if sts.Spec.Replicas != nil {
			want = *sts.Spec.Replicas
		}
		if sts.Status.ReadyReplicas >= want {
			return nil
		}
		if since.IsZero() {
			since = k.Clock.Now()
			msg := fmt.Sprintf("waiting for %d/%d replicas to be ready before restarting pod %s for a filesystem resize",
				sts.Status.ReadyReplicas, want, pod.Name)
			k.Log.Warn(msg, "statefulset", owner)
			k.Recorder.Warning(events.StatefulSetRef(pod.Namespace, owner), ReasonReplicasNotReady, msg)
		}
		if k.NoProgressTimeout > 0 && k.Clock.Now().Sub(since) >= k.NoProgressTimeout {
			return fmt.Errorf("statefulset %s: only %d/%d replicas ready after %s; pod %s was not restarted for its filesystem resize",
				owner, sts.Status.ReadyReplicas, want, k.NoProgressTimeout, pod.Name)
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (k *K8s) markRestarted(ctx context.Context, pod *corev1.Pod) error {
	meta := &metav1.ObjectMeta{}
	state.SetRestarted(meta, k.Clock.Now())
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": meta.Annotations}})
	if err != nil {
		return err
	}
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		_, err := k.Client.CoreV1().PersistentVolumeClaims(pod.Namespace).
			Patch(ctx, v.PersistentVolumeClaim.ClaimName, types.MergePatchType, body, metav1.PatchOptions{FieldManager: FieldManager})
		if err != nil {
			return fmt.Errorf("annotate pvc %s: %w", v.PersistentVolumeClaim.ClaimName, err)
		}
	}
	k.Recorder.Normal(podRef(pod), ReasonPodRestarted, fmt.Sprintf("pod %s restarted to finish the filesystem resize", pod.Name))
	return nil
}

func podRef(p *corev1.Pod) corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID}
}

const orphanAttempts = 3

// OrphanDelete deletes sts without its pods. A different UID or different
// volumeClaimTemplates than the snapshot is a conflict; other spec edits (an
// operator bumping the generation) are not. The delete is preconditioned on the
// resourceVersion returned by the phase patch, and the read-patch is retried
// when something else writes in between.
func (k *K8s) OrphanDelete(ctx context.Context, sts *appsv1.StatefulSet) error {
	api := k.Client.AppsV1().StatefulSets(sts.Namespace)
	var patched *appsv1.StatefulSet
	for attempt := 1; ; attempt++ {
		live, err := api.Get(ctx, sts.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get statefulset %s: %w", sts.Name, err)
		}
		if live.UID != sts.UID {
			return apierrors.NewConflict(appsv1.Resource("statefulsets"), sts.Name,
				fmt.Errorf("replaced since it was read (uid %s, now %s)", sts.UID, live.UID))
		}
		if !apiequality.Semantic.DeepEqual(sts.Spec.VolumeClaimTemplates, live.Spec.VolumeClaimTemplates) {
			return apierrors.NewConflict(appsv1.Resource("statefulsets"), sts.Name,
				fmt.Errorf("volumeClaimTemplates changed since it was read"))
		}
		body, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"resourceVersion": live.ResourceVersion,
			"annotations":     map[string]string{state.KeyPhase: string(state.PhaseRecreating)},
		}})
		if err != nil {
			return err
		}
		patched, err = api.Patch(ctx, sts.Name, types.MergePatchType, body, metav1.PatchOptions{FieldManager: FieldManager})
		if apierrors.IsConflict(err) && attempt < orphanAttempts {
			continue
		}
		if err != nil {
			return fmt.Errorf("mark statefulset %s recreating: %w", sts.Name, err)
		}
		break
	}
	policy := metav1.DeletePropagationOrphan
	uid, rv := patched.UID, patched.ResourceVersion
	err := api.Delete(ctx, sts.Name, metav1.DeleteOptions{
		PropagationPolicy: &policy,
		Preconditions:     &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
	})
	if err != nil {
		return fmt.Errorf("orphan-delete statefulset %s: %w", sts.Name, err)
	}
	for {
		_, err := api.Get(ctx, sts.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil {
			return fmt.Errorf("get statefulset %s: %w", sts.Name, err)
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
	k.Recorder.Normal(events.StatefulSetRef(sts.Namespace, sts.Name), ReasonSTSOrphaned,
		fmt.Sprintf("StatefulSet %s deleted with orphaned pods; it is recreated with the new volumeClaimTemplates", sts.Name))
	return nil
}
