// Package statefulsets is the pre-ready step that creates, applies and
// resizes the StatefulSets described by desired-spec ConfigMaps.
package statefulsets

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/apply"
	"github.com/stackvista/suse-observability-migration-controller/internal/controller"
	"github.com/stackvista/suse-observability-migration-controller/internal/events"
	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/resize"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

// RestoreAnnotation is set by stackstate-backup-cli on workloads it scales
// down for a restore.
const RestoreAnnotation = "stackstate.com/restore-in-progress"

// Event reasons.
const (
	ReasonRestoreLock = "RestoreInProgress"
	ReasonNotOwned    = "StatefulSetNotOwned"
	ReasonConflict    = "ApplyConflict"
	ReasonCreated     = "StatefulSetCreated"
	ReasonRollout     = "WaitingForRollout"
)

// Errors returned by Run; the controller retries the pass on any of them.
var (
	ErrRestoreLock = errors.New("restore in progress")
	ErrNotOwned    = errors.New("statefulset is not owned by its desired-spec ConfigMap")
	ErrConflict    = errors.New("apply conflict")
)

// Handover deals with a live StatefulSet that the controller does not own.
// Release returns nil once the StatefulSet is gone and may be created.
type Handover interface {
	Release(ctx context.Context, t target.Target, live *appsv1.StatefulSet) error
}

// Refuse is the Handover that never takes over a StatefulSet.
type Refuse struct{}

func (Refuse) Release(context.Context, target.Target, *appsv1.StatefulSet) error { return ErrNotOwned }

// Step implements controller.Step.
type Step struct {
	Namespace string
	Client    kubernetes.Interface
	Targets   target.Source
	Handover  Handover
	Resize    resize.Deps
	ResizeCfg resize.Config
	Recorder  events.Recorder
	Poll      time.Duration
	Log       *slog.Logger
}

var _ controller.Step = (*Step)(nil)

func (s *Step) Name() string { return "statefulsets" }

func (s *Step) Phase() controller.Phase { return controller.PreReady }

func (s *Step) Run(ctx context.Context) error {
	if err := s.restoreLock(ctx); err != nil {
		return err
	}
	ts, err := s.Targets.Load(ctx, s.Namespace)
	if err != nil {
		return err
	}
	ls, err := live.Snapshot(ctx, s.Client, s.Namespace, ts)
	if err != nil {
		return err
	}
	for _, t := range ts {
		cur := ls.StatefulSets[t.StatefulSet]
		if cur == nil || Owned(cur, t) {
			continue
		}
		if err := s.handover().Release(ctx, t, cur); err != nil {
			s.Recorder.Warning(events.StatefulSetRef(s.Namespace, t.StatefulSet), ReasonNotOwned,
				fmt.Sprintf("StatefulSet %s has no ownerReference to ConfigMap %s; the controller does not change it", t.StatefulSet, t.ConfigMap))
			return fmt.Errorf("statefulset %s: %w", t.StatefulSet, err)
		}
		ls.StatefulSets[t.StatefulSet] = nil
	}
	if err := resize.Run(ctx, s.ResizeCfg, s.resizeDeps(), ts, ls); err != nil {
		return err
	}
	var conflicts []error
	for _, t := range ts {
		if err := s.apply(ctx, t, ls.StatefulSets[t.StatefulSet]); err != nil {
			var ce *apply.ConflictError
			if !errors.As(err, &ce) {
				return err
			}
			s.Recorder.Warning(events.StatefulSetRef(s.Namespace, t.StatefulSet), ReasonConflict, ce.Error())
			conflicts = append(conflicts, err)
		}
	}
	if len(conflicts) > 0 {
		return fmt.Errorf("%w: %w", ErrConflict, errors.Join(conflicts...))
	}
	for _, t := range ts {
		if err := s.awaitRollout(ctx, t.StatefulSet); err != nil {
			return err
		}
	}
	return nil
}

func (s *Step) handover() Handover {
	if s.Handover == nil {
		return Refuse{}
	}
	return s.Handover
}

func (s *Step) resizeDeps() resize.Deps {
	d := s.Resize
	if d.Out == nil {
		d.Out = io.Discard
	}
	return d
}

// Owned reports whether sts has a controller ownerReference to t's ConfigMap.
func Owned(sts *appsv1.StatefulSet, t target.Target) bool {
	for _, o := range sts.OwnerReferences {
		if o.Kind == "ConfigMap" && o.APIVersion == "v1" && o.Name == t.ConfigMap && o.UID == t.ConfigMapUID {
			return true
		}
	}
	return false
}

func (s *Step) restoreLock(ctx context.Context) error {
	deps, err := s.Client.AppsV1().Deployments(s.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list deployments: %w", err)
	}
	for _, d := range deps.Items {
		if v, ok := d.Annotations[RestoreAnnotation]; ok {
			return s.locked("Deployment", d.Name, v)
		}
	}
	sts, err := s.Client.AppsV1().StatefulSets(s.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list statefulsets: %w", err)
	}
	for _, x := range sts.Items {
		if v, ok := x.Annotations[RestoreAnnotation]; ok {
			return s.locked("StatefulSet", x.Name, v)
		}
	}
	return nil
}

func (s *Step) locked(kind, name, value string) error {
	ref := events.StatefulSetRef(s.Namespace, name)
	if kind == "Deployment" {
		ref.Kind = "Deployment"
	}
	msg := fmt.Sprintf("%s %s is annotated %s=%s; no changes until the restore finishes", kind, name, RestoreAnnotation, value)
	s.Recorder.Warning(ref, ReasonRestoreLock, msg)
	return fmt.Errorf("%w: %s %s", ErrRestoreLock, kind, name)
}

// apply creates or applies t. prev is the StatefulSet as it was before the
// resize, used to carry env over a recreate.
func (s *Step) apply(ctx context.Context, t target.Target, prev *appsv1.StatefulSet) error {
	cur, err := s.Client.AppsV1().StatefulSets(s.Namespace).Get(ctx, t.StatefulSet, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		cur = nil
	case err != nil:
		return fmt.Errorf("get statefulset %s: %w", t.StatefulSet, err)
	case !Owned(cur, t):
		return fmt.Errorf("statefulset %s: %w", t.StatefulSet, ErrNotOwned)
	}
	if _, err := apply.Apply(ctx, s.Client, apply.Desired(t, cur, prev), cur); err != nil {
		return err
	}
	if cur == nil {
		s.Recorder.Normal(events.StatefulSetRef(s.Namespace, t.StatefulSet), ReasonCreated,
			fmt.Sprintf("StatefulSet %s created from ConfigMap %s", t.StatefulSet, t.ConfigMap))
	}
	return nil
}

// RolledOut reports whether every replica runs the current revision and is
// ready. Old pods that are still terminating keep it false.
func RolledOut(sts *appsv1.StatefulSet) bool {
	want := int32(1)
	if sts.Spec.Replicas != nil {
		want = *sts.Spec.Replicas
	}
	st := sts.Status
	if st.ObservedGeneration < sts.Generation || st.ReadyReplicas < want || st.Replicas > want {
		return false
	}
	if sts.Spec.UpdateStrategy.Type == appsv1.OnDeleteStatefulSetStrategyType {
		return true
	}
	return st.UpdatedReplicas >= want && st.CurrentRevision == st.UpdateRevision
}

func (s *Step) awaitRollout(ctx context.Context, name string) error {
	api := s.Client.AppsV1().StatefulSets(s.Namespace)
	reported := false
	for {
		sts, err := api.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get statefulset %s: %w", name, err)
		}
		if RolledOut(sts) {
			return nil
		}
		if !reported {
			reported = true
			s.Log.Info("waiting for rollout", "statefulset", name)
			s.Recorder.Normal(events.StatefulSetRef(s.Namespace, name), ReasonRollout,
				fmt.Sprintf("waiting for StatefulSet %s to roll out (%d/%d ready)", name, sts.Status.ReadyReplicas, replicas(sts)))
		}
		t := time.NewTimer(s.poll())
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func replicas(sts *appsv1.StatefulSet) int32 {
	if sts.Spec.Replicas == nil {
		return 1
	}
	return *sts.Spec.Replicas
}

func (s *Step) poll() time.Duration {
	if s.Poll <= 0 {
		return 5 * time.Second
	}
	return s.Poll
}
