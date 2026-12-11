// Package apply server-side applies desired StatefulSets with the controller's
// ownership rules.
package apply

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

// Field managers. Replicas has its own manager: a replicas-only apply under
// the main manager would give up every other field.
const (
	Manager         = "migration-controller"
	ReplicasManager = "migration-controller-replicas"
)

// CarriedEnv lists container env vars set by other controllers; the apply
// always uses their live value. kafkaup-operator sets the Kafka protocol.
var CarriedEnv = []string{"KAFKA_CFG_INTER_BROKER_PROTOCOL_VERSION"}

// ConflictError is an apply rejected because another field manager owns fields.
type ConflictError struct {
	StatefulSet string
	Conflicts   []string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("statefulset %s: apply conflicts: %s", e.StatefulSet, strings.Join(e.Conflicts, "; "))
}

// Desired builds the object to apply: the target's spec, owned by its
// ConfigMap. A live StatefulSet keeps its volumeClaimTemplates (immutable;
// size changes go through a recreate) and carried env values; prev supplies
// carried env when the StatefulSet was just deleted for a recreate.
func Desired(t target.Target, live, prev *appsv1.StatefulSet) *appsv1.StatefulSet {
	d := t.Spec.DeepCopy()
	d.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"}
	d.ResourceVersion, d.UID, d.ManagedFields, d.CreationTimestamp = "", "", nil, metav1.Time{}
	d.Status = appsv1.StatefulSetStatus{}
	d.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "v1", Kind: "ConfigMap", Name: t.ConfigMap, UID: t.ConfigMapUID,
		Controller: ptr(true), BlockOwnerDeletion: ptr(false),
	}}
	if live != nil {
		d.Spec.VolumeClaimTemplates = live.Spec.VolumeClaimTemplates
	}
	src := live
	if src == nil {
		src = prev
	}
	if src != nil {
		carryEnv(&d.Spec.Template.Spec, &src.Spec.Template.Spec)
	}
	return d
}

func ptr[T any](v T) *T { return &v }

func carryEnv(dst, src *corev1.PodSpec) {
	liveEnv := map[string]map[string]string{}
	for _, cs := range [][]corev1.Container{src.InitContainers, src.Containers} {
		for _, c := range cs {
			for _, e := range c.Env {
				if isCarried(e.Name) && e.ValueFrom == nil {
					if liveEnv[c.Name] == nil {
						liveEnv[c.Name] = map[string]string{}
					}
					liveEnv[c.Name][e.Name] = e.Value
				}
			}
		}
	}
	for _, cs := range [][]corev1.Container{dst.InitContainers, dst.Containers} {
		for i := range cs {
			for name, val := range liveEnv[cs[i].Name] {
				setEnv(&cs[i], name, val)
			}
		}
	}
}

func isCarried(name string) bool {
	for _, n := range CarriedEnv {
		if n == name {
			return true
		}
	}
	return false
}

func setEnv(c *corev1.Container, name, val string) {
	for i := range c.Env {
		if c.Env[i].Name == name {
			c.Env[i].Value, c.Env[i].ValueFrom = val, nil
			return
		}
	}
	c.Env = append(c.Env, corev1.EnvVar{Name: name, Value: val})
}

// ReplicasOwnedElsewhere reports whether a manager other than Manager owns
// spec.replicas, for example backup-cli's sts-backup.
func ReplicasOwnedElsewhere(live *appsv1.StatefulSet) bool {
	if live == nil {
		return false
	}
	for _, mf := range live.ManagedFields {
		if mf.Manager == Manager || mf.FieldsV1 == nil {
			continue
		}
		var f map[string]any
		if json.Unmarshal(mf.FieldsV1.GetRawBytes(), &f) != nil {
			continue
		}
		if spec, ok := f["f:spec"].(map[string]any); ok {
			if _, ok := spec["f:replicas"]; ok {
				return true
			}
		}
	}
	return false
}

// Apply server-side applies d without force. When another manager owns
// spec.replicas, the main apply leaves it out and ReplicasManager force-applies
// only replicas; otherwise leaving it out would reset it to 1.
func Apply(ctx context.Context, c kubernetes.Interface, d, live *appsv1.StatefulSet) (*appsv1.StatefulSet, error) {
	split := ReplicasOwnedElsewhere(live) && d.Spec.Replicas != nil
	body, err := body(d, split)
	if err != nil {
		return nil, err
	}
	api := c.AppsV1().StatefulSets(d.Namespace)
	out, err := api.Patch(ctx, d.Name, types.ApplyPatchType, body, metav1.PatchOptions{FieldManager: Manager, Force: ptr(false)})
	if err != nil {
		return nil, conflict(d.Name, err)
	}
	if !split {
		return out, nil
	}
	rb, err := json.Marshal(map[string]any{
		"apiVersion": "apps/v1", "kind": "StatefulSet",
		"metadata": map[string]any{"name": d.Name, "namespace": d.Namespace},
		"spec":     map[string]any{"replicas": *d.Spec.Replicas},
	})
	if err != nil {
		return nil, err
	}
	out, err = api.Patch(ctx, d.Name, types.ApplyPatchType, rb, metav1.PatchOptions{FieldManager: ReplicasManager, Force: ptr(true)})
	if err != nil {
		return nil, fmt.Errorf("apply replicas of statefulset %s: %w", d.Name, err)
	}
	return out, nil
}

func body(d *appsv1.StatefulSet, withoutReplicas bool) ([]byte, error) {
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	delete(m, "status")
	if md, ok := m["metadata"].(map[string]any); ok {
		delete(md, "creationTimestamp")
	}
	if withoutReplicas {
		if spec, ok := m["spec"].(map[string]any); ok {
			delete(spec, "replicas")
		}
	}
	return json.Marshal(m)
}

func conflict(name string, err error) error {
	var se apierrors.APIStatus
	if !apierrors.IsConflict(err) || !errors.As(err, &se) || se.Status().Details == nil {
		return fmt.Errorf("apply statefulset %s: %w", name, err)
	}
	var out []string
	for _, c := range se.Status().Details.Causes {
		if c.Type == metav1.CauseTypeFieldManagerConflict {
			out = append(out, c.Message+" on "+c.Field)
		}
	}
	if len(out) == 0 {
		return fmt.Errorf("apply statefulset %s: %w", name, err)
	}
	return &ConflictError{StatefulSet: name, Conflicts: out}
}
