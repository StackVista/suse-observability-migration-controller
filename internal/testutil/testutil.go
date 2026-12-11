// Package testutil builds fixtures and a simulated cluster for tests.
package testutil

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const NS = "ns"

// Q parses a quantity and panics on error.
func Q(s string) resource.Quantity { return resource.MustParse(s) }

// Ptr returns a pointer to v.
func Ptr[T any](v T) *T { return &v }

// STS returns a StatefulSet with one volumeClaimTemplate.
func STS(name, vct, size, sc string, modes ...corev1.PersistentVolumeAccessMode) *appsv1.StatefulSet {
	if len(modes) == 0 {
		modes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: NS, UID: "uid-" + "sts", ResourceVersion: "1"},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: vct},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: Ptr(sc),
					AccessModes:      modes,
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: Q(size)}},
				},
			}},
		},
	}
}

// PVC returns a bound PVC of a StatefulSet ordinal.
func PVC(vct, sts string, ordinal int, size string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%s-%d", vct, sts, ordinal), Namespace: NS},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: Ptr("gp3"),
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: Q(size)}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: Q(size)},
		},
	}
}

// DesiredCM returns a desired-spec ConfigMap whose StatefulSet has one
// volumeClaimTemplate "data" and one container "main".
func DesiredCM(sts, size, sc string) *corev1.ConfigMap {
	scLine := ""
	if sc != "" {
		scLine = "\n        storageClassName: " + sc
	}
	return DesiredCMYAML(sts, fmt.Sprintf(`apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: %[1]s
  labels:
    app: %[1]s
spec:
  replicas: 1
  serviceName: %[1]s
  selector:
    matchLabels:
      app: %[1]s
  template:
    metadata:
      labels:
        app: %[1]s
    spec:
      containers:
        - name: main
          image: example.com/%[1]s:1
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]%[3]s
        resources:
          requests:
            storage: %[2]s
`, sts, size, scLine))
}

// DesiredCMYAML returns a desired-spec ConfigMap holding manifest.
func DesiredCMYAML(sts, manifest string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: sts + "-desired-spec", Namespace: NS, UID: types.UID("uid-cm-" + sts),
			Labels: map[string]string{"migration-controller.observability.suse.com/desired-spec": "true"},
		},
		Data: map[string]string{"statefulset.yaml": manifest},
	}
}

// Pod returns a running, Ready pod that mounts the ordinal's PVC.
func Pod(sts string, ordinal int, vct string) *corev1.Pod {
	name := fmt.Sprintf("%s-%d", sts, ordinal)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: NS, UID: types.UID("uid-" + name)},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: "data",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: fmt.Sprintf("%s-%s-%d", vct, sts, ordinal),
			}},
		}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}
