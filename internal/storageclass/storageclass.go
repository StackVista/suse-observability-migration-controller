// Package storageclass tells whether a StorageClass allows volume expansion.
package storageclass

import (
	"context"
	"fmt"
	"log/slog"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// Verdict is the answer of a Checker; Unknown when the check is off.
type Verdict string

const (
	Yes     Verdict = "Yes"
	No      Verdict = "No"
	Unknown Verdict = "Unknown"
)

// Checker reports whether a StorageClass allows volume expansion.
type Checker interface {
	Expandable(ctx context.Context, scName string) (Verdict, error)
}

// NoopChecker is used when the check is disabled and always answers Unknown.
type NoopChecker struct{ Log *slog.Logger }

func (n NoopChecker) Expandable(context.Context, string) (Verdict, error) {
	if n.Log != nil {
		n.Log.Info("storage class expansion check disabled")
	}
	return Unknown, nil
}

// APIChecker reads allowVolumeExpansion from the StorageClass. A missing class
// is No; a Forbidden read is an error because the verdict would be a guess.
type APIChecker struct {
	Client kubernetes.Interface
	Log    *slog.Logger
}

func (a APIChecker) Expandable(ctx context.Context, name string) (Verdict, error) {
	sc, err := a.Client.StorageV1().StorageClasses().Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		if a.Log != nil {
			a.Log.Warn("storage class does not exist", "storageClass", name)
		}
		return No, nil
	case apierrors.IsForbidden(err):
		return Unknown, fmt.Errorf("get storageclass %q is forbidden; the resizer ClusterRole needs get on storageclasses.storage.k8s.io: %w", name, err)
	case err != nil:
		return Unknown, fmt.Errorf("get storageclass %q: %w", name, err)
	}
	if sc.AllowVolumeExpansion != nil && *sc.AllowVolumeExpansion {
		return Yes, nil
	}
	return No, nil
}
