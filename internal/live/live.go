// Package live reads the current StatefulSets, PVCs and pods for the targets.
package live

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

// State is a snapshot of the cluster objects a plan is built from, keyed by name.
type State struct {
	StatefulSets map[string]*appsv1.StatefulSet
	PVCs         map[string]*corev1.PersistentVolumeClaim
	PodByPVC     map[string]*corev1.Pod
}

// PVC is a claim with its StatefulSet ordinal.
type PVC struct {
	Ordinal int
	PVC     *corev1.PersistentVolumeClaim
}

// Snapshot reads the targets' StatefulSets (nil when missing) and the namespace's PVCs and pods.
func Snapshot(ctx context.Context, c kubernetes.Interface, ns string, targets []target.Target) (State, error) {
	s := State{
		StatefulSets: map[string]*appsv1.StatefulSet{},
		PVCs:         map[string]*corev1.PersistentVolumeClaim{},
		PodByPVC:     map[string]*corev1.Pod{},
	}
	for _, t := range targets {
		sts, err := c.AppsV1().StatefulSets(ns).Get(ctx, t.StatefulSet, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			s.StatefulSets[t.StatefulSet] = nil
		case err != nil:
			return State{}, fmt.Errorf("get StatefulSet %q: %w", t.StatefulSet, err)
		default:
			s.StatefulSets[t.StatefulSet] = sts
		}
	}
	pvcs, err := c.CoreV1().PersistentVolumeClaims(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return State{}, fmt.Errorf("list PVCs: %w", err)
	}
	for i := range pvcs.Items {
		s.PVCs[pvcs.Items[i].Name] = &pvcs.Items[i]
	}
	pods, err := c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return State{}, fmt.Errorf("list pods: %w", err)
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				s.PodByPVC[v.PersistentVolumeClaim.ClaimName] = p
			}
		}
	}
	return s, nil
}

// ClaimsFor returns the PVCs of a volumeClaimTemplate, sorted by ordinal.
func (s State) ClaimsFor(vct, sts string) []PVC {
	re := regexp.MustCompile("^" + regexp.QuoteMeta(vct+"-"+sts) + `-(\d+)$`)
	var out []PVC
	for name, pvc := range s.PVCs {
		m := re.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		out = append(out, PVC{Ordinal: n, PVC: pvc})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ordinal < out[j].Ordinal })
	return out
}
