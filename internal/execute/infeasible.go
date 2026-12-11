package execute

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const recoverHint = "set the PVC storage request back to its current capacity to clear it"

// ErrResizeInfeasible reports a resize Kubernetes marked as failed for good.
type ErrResizeInfeasible struct {
	PVC     string
	Stage   string
	Message string
}

func (e *ErrResizeInfeasible) Error() string {
	return fmt.Sprintf("pvc/%s: %s resize infeasible: %s; %s", e.PVC, e.Stage, e.Message, recoverHint)
}

// InfeasibleStage returns "controller" or "node" when the PVC's resize is infeasible.
func InfeasibleStage(pvc *corev1.PersistentVolumeClaim) (string, bool) {
	switch pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] {
	case corev1.PersistentVolumeClaimControllerResizeInfeasible:
		return "controller", true
	case corev1.PersistentVolumeClaimNodeResizeInfeasible:
		return "node", true
	}
	return "", false
}

// ResizeErrorMessage returns the driver message of a ControllerResizeError or NodeResizeError condition.
func ResizeErrorMessage(pvc *corev1.PersistentVolumeClaim) string {
	msg := ""
	for _, c := range pvc.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimControllerResizeError || c.Type == corev1.PersistentVolumeClaimNodeResizeError {
			msg = strings.TrimSpace(c.Message)
		}
	}
	return msg
}
