// Package plan compares the desired volume sizes with the cluster and decides
// what to expand and which StatefulSets to recreate.
package plan

import (
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/stackvista/suse-observability-migration-controller/internal/live"
	"github.com/stackvista/suse-observability-migration-controller/internal/target"
)

// Event reasons for plan findings.
const (
	ReasonTemplateChange     = "UnsupportedTemplateChange"
	ReasonVolumeLarger       = "VolumeLargerThanDesired"
	ReasonTemplateSmallerPVC = "TemplateSmallerThanPVC"
)

// Finding is a failure or warning about one object.
type Finding struct {
	Kind    string
	Name    string
	Reason  string
	Message string
}

// PVCExpand grows one PVC.
type PVCExpand struct {
	Name    string
	VCT     string
	Ordinal int
	From    resource.Quantity
	To      resource.Quantity
}

// TemplateChange is a volumeClaimTemplate size the recreated StatefulSet gets.
type TemplateChange struct {
	VCT  string
	From resource.Quantity
	To   resource.Quantity
}

// Item is the work for one StatefulSet.
type Item struct {
	StatefulSet     string
	Expand          []PVCExpand
	Recreate        bool
	TemplateChanges []TemplateChange
}

// Plan is the result of planning; any Failure stops the run before changes.
type Plan struct {
	Items    []Item
	Failures []Finding
	Warnings []Finding
}

// HasChanges reports whether the plan changes anything.
func (p Plan) HasChanges() bool { return len(p.Items) > 0 }

// Planner builds a Plan.
type Planner interface {
	Plan(ts []target.Target, ls live.State) Plan
}

// Default is the Planner used by the binary.
type Default struct{}

func (Default) Plan(ts []target.Target, ls live.State) Plan { return Build(ts, ls) }

// Build plans every target. A desired size below the live template only
// changes the template; PVCs are never shrunk.
func Build(ts []target.Target, ls live.State) Plan {
	var p Plan
	for _, t := range ts {
		item := Item{StatefulSet: t.StatefulSet}
		sts := ls.StatefulSets[t.StatefulSet]
		for _, v := range t.VCTs {
			planVCT(&p, &item, t.StatefulSet, v, sts, ls)
		}
		if len(item.Expand) > 0 || item.Recreate {
			p.Items = append(p.Items, item)
		}
	}
	return p
}

func liveTemplate(sts *appsv1.StatefulSet, name string) *corev1.PersistentVolumeClaim {
	if sts == nil {
		return nil
	}
	for i := range sts.Spec.VolumeClaimTemplates {
		if sts.Spec.VolumeClaimTemplates[i].Name == name {
			return &sts.Spec.VolumeClaimTemplates[i]
		}
	}
	return nil
}

func requested(pvc *corev1.PersistentVolumeClaim) resource.Quantity {
	return pvc.Spec.Resources.Requests[corev1.ResourceStorage]
}

func derefSC(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func sameModes(a, b []corev1.PersistentVolumeAccessMode) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

func planVCT(p *Plan, item *Item, stsName string, v target.VCT, sts *appsv1.StatefulSet, ls live.State) {
	claims := ls.ClaimsFor(v.Name, stsName)
	desired := v.Storage
	stsRef := func(reason, msg string) Finding {
		return Finding{Kind: "StatefulSet", Name: stsName, Reason: reason, Message: msg}
	}

	for _, c := range claims {
		reqd := requested(c.PVC)
		if reqd.Cmp(desired) > 0 {
			p.Warnings = append(p.Warnings, Finding{
				Kind: "PersistentVolumeClaim", Name: c.PVC.Name, Reason: ReasonVolumeLarger,
				Message: fmt.Sprintf("PVC requests %s, larger than desired %s; it is left as is", reqd.String(), desired.String()),
			})
		}
	}

	expandBelow := func() {
		for _, c := range claims {
			if cur := requested(c.PVC); cur.Cmp(desired) < 0 {
				item.Expand = append(item.Expand, PVCExpand{
					Name: c.PVC.Name, VCT: v.Name, Ordinal: c.Ordinal, From: cur.DeepCopy(), To: desired.DeepCopy(),
				})
			}
		}
	}

	if sts == nil {
		expandBelow()
		return
	}

	tmpl := liveTemplate(sts, v.Name)
	if tmpl == nil {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q is not in the live StatefulSet; adding or removing volumeClaimTemplates is not supported", v.Name)))
		return
	}
	if derefSC(tmpl.Spec.StorageClassName) != derefSC(v.StorageClassName) {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q: storageClassName change %q -> %q is not supported",
				v.Name, derefSC(tmpl.Spec.StorageClassName), derefSC(v.StorageClassName))))
		return
	}
	if !sameModes(tmpl.Spec.AccessModes, v.AccessModes) {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q: accessModes change %v -> %v is not supported",
				v.Name, tmpl.Spec.AccessModes, v.AccessModes)))
		return
	}

	cur := requested(tmpl)
	cmp := desired.Cmp(cur)

	switch {
	case cmp < 0:
		item.Recreate = true
		item.TemplateChanges = append(item.TemplateChanges, TemplateChange{VCT: v.Name, From: cur.DeepCopy(), To: desired.DeepCopy()})
		p.Warnings = append(p.Warnings, stsRef(ReasonTemplateSmallerPVC,
			fmt.Sprintf("volumeClaimTemplate %q: template %s is recreated as %s; existing PVCs are not shrunk", v.Name, cur.String(), desired.String())))
	case cmp == 0:
		expandBelow()
	default:
		item.Recreate = true
		item.TemplateChanges = append(item.TemplateChanges, TemplateChange{VCT: v.Name, From: cur.DeepCopy(), To: desired.DeepCopy()})
		expandBelow()
	}
}
