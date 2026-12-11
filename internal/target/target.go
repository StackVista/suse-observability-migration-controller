// Package target loads the desired StatefulSets the chart renders into ConfigMaps.
package target

import (
	"context"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"
)

// Label and data key of a desired-spec ConfigMap; see the README.
const (
	LabelDesiredSpec = "migration-controller.observability.suse.com/desired-spec"
	KeyStatefulSet   = "statefulset.yaml"
)

// VCT is the desired state of one volumeClaimTemplate.
type VCT struct {
	Name             string
	StorageClassName *string
	AccessModes      []corev1.PersistentVolumeAccessMode
	Storage          resource.Quantity
}

// Target is one desired StatefulSet and the ConfigMap that holds it.
type Target struct {
	ConfigMap    string
	ConfigMapUID types.UID
	StatefulSet  string
	Spec         *appsv1.StatefulSet
	VCTs         []VCT
}

// Source loads the desired StatefulSets of a namespace.
type Source interface {
	Load(ctx context.Context, ns string) ([]Target, error)
}

// ConfigMapSource reads targets from labelled ConfigMaps.
type ConfigMapSource struct {
	Client kubernetes.Interface
}

// Load returns the targets in processing order.
func (s ConfigMapSource) Load(ctx context.Context, ns string) ([]Target, error) {
	list, err := s.Client.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{
		LabelSelector: LabelDesiredSpec + "=true",
	})
	if err != nil {
		return nil, fmt.Errorf("list desired-spec ConfigMaps: %w", err)
	}
	var out []Target
	seen := map[string]string{}
	for i := range list.Items {
		cm := &list.Items[i]
		if cm.DeletionTimestamp != nil {
			continue
		}
		t, err := Parse(cm)
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[t.StatefulSet]; dup {
			return nil, fmt.Errorf("StatefulSet %q is desired by both ConfigMap %q and %q", t.StatefulSet, prev, cm.Name)
		}
		seen[t.StatefulSet] = cm.Name
		out = append(out, t)
	}
	Sort(out)
	return out, nil
}

// Parse reads one desired-spec ConfigMap.
func Parse(cm *corev1.ConfigMap) (Target, error) {
	raw := strings.TrimSpace(cm.Data[KeyStatefulSet])
	if raw == "" {
		return Target{}, fmt.Errorf("ConfigMap %q: missing data key %q", cm.Name, KeyStatefulSet)
	}
	sts := &appsv1.StatefulSet{}
	if err := yaml.UnmarshalStrict([]byte(raw), sts); err != nil {
		return Target{}, fmt.Errorf("ConfigMap %q: parse %s: %w", cm.Name, KeyStatefulSet, err)
	}
	if sts.APIVersion != "apps/v1" || sts.Kind != "StatefulSet" {
		return Target{}, fmt.Errorf("ConfigMap %q: %s is %s %s, want apps/v1 StatefulSet", cm.Name, KeyStatefulSet, sts.APIVersion, sts.Kind)
	}
	if sts.Name == "" {
		return Target{}, fmt.Errorf("ConfigMap %q: StatefulSet has no name", cm.Name)
	}
	if sts.Namespace != "" && sts.Namespace != cm.Namespace {
		return Target{}, fmt.Errorf("ConfigMap %q: StatefulSet namespace %q differs from the ConfigMap's", cm.Name, sts.Namespace)
	}
	sts.Namespace = cm.Namespace
	if len(sts.Spec.VolumeClaimTemplates) == 0 {
		return Target{}, fmt.Errorf("ConfigMap %q: StatefulSet %q has no volumeClaimTemplates", cm.Name, sts.Name)
	}
	t := Target{ConfigMap: cm.Name, ConfigMapUID: cm.UID, StatefulSet: sts.Name, Spec: sts}
	names := map[string]bool{}
	for _, v := range sts.Spec.VolumeClaimTemplates {
		if v.Name == "" {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate without name", cm.Name)
		}
		if names[v.Name] {
			return Target{}, fmt.Errorf("ConfigMap %q: duplicate volumeClaimTemplate %q", cm.Name, v.Name)
		}
		names[v.Name] = true
		if len(v.Spec.AccessModes) == 0 {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate %q has no accessModes", cm.Name, v.Name)
		}
		q, ok := v.Spec.Resources.Requests[corev1.ResourceStorage]
		if !ok {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate %q has no storage request", cm.Name, v.Name)
		}
		t.VCTs = append(t.VCTs, VCT{Name: v.Name, StorageClassName: v.Spec.StorageClassName, AccessModes: v.Spec.AccessModes, Storage: q})
	}
	return t, nil
}

var datastoreOrder = []string{"elasticsearch", "kafka", "zookeeper", "clickhouse", "hbase", "victoria-metrics"}

func rank(sts string) int {
	for i, p := range datastoreOrder {
		if strings.Contains(sts, p) {
			return i
		}
	}
	return len(datastoreOrder)
}

// Sort orders targets by datastore, then by name, so runs are deterministic.
func Sort(ts []Target) {
	sort.SliceStable(ts, func(i, j int) bool {
		ri, rj := rank(ts[i].StatefulSet), rank(ts[j].StatefulSet)
		if ri != rj {
			return ri < rj
		}
		return ts[i].StatefulSet < ts[j].StatefulSet
	})
}
