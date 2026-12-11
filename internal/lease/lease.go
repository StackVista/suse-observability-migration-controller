// Package lease serializes controller passes in a namespace with a coordination Lease.
package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	coordv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/stackvista/suse-observability-migration-controller/internal/clock"
)

// Defaults for Options.
const (
	DefaultName     = "suse-observability-migration-controller"
	DefaultDuration = 30 * time.Second
	DefaultRenew    = 10 * time.Second
	DefaultRetry    = 2 * time.Second
	releaseTimeout  = 10 * time.Second
)

// ErrLost is the cancel cause of the run context when a renewal fails.
var ErrLost = errors.New("lease lost")

// Options tunes the Lease; zero fields use the defaults.
type Options struct {
	Name       string
	Duration   time.Duration
	RenewEvery time.Duration
	RetryEvery time.Duration
	Clock      clock.Clock
}

func (o *Options) defaults() {
	if o.Name == "" {
		o.Name = DefaultName
	}
	if o.Duration <= 0 {
		o.Duration = DefaultDuration
	}
	if o.RenewEvery <= 0 {
		o.RenewEvery = DefaultRenew
	}
	if o.RetryEvery <= 0 {
		o.RetryEvery = DefaultRetry
	}
	if o.Clock == nil {
		o.Clock = clock.Real{}
	}
}

// Held is an acquired Lease that is renewed until Release.
type Held struct {
	client kubernetes.Interface
	ns     string
	opts   Options
	holder string
	cancel context.CancelCauseFunc
	stop   chan struct{}
	done   chan struct{}
	once   sync.Once
}

// Acquire waits until the Lease is free or expired, then takes it. The returned
// context is cancelled with cause ErrLost if a renewal fails.
func Acquire(ctx context.Context, c kubernetes.Interface, ns, holder string, o Options) (*Held, context.Context, error) {
	o.defaults()
	for {
		ok, err := tryAcquire(ctx, c, ns, holder, o)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(o.RetryEvery):
		}
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	h := &Held{client: c, ns: ns, opts: o, holder: holder, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{})}
	go h.renewLoop(runCtx)
	return h, runCtx, nil
}

func (o Options) secs() *int32 {
	s := int32(o.Duration / time.Second)
	return &s
}

func tryAcquire(ctx context.Context, c kubernetes.Interface, ns, holder string, o Options) (bool, error) {
	leases := c.CoordinationV1().Leases(ns)
	now := metav1.NewMicroTime(o.Clock.Now())
	l, err := leases.Get(ctx, o.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = leases.Create(ctx, &coordv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: o.Name, Namespace: ns},
			Spec: coordv1.LeaseSpec{
				HolderIdentity: &holder, LeaseDurationSeconds: o.secs(), AcquireTime: &now, RenewTime: &now,
			},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return false, nil
		}
		return err == nil, wrap(err, "create")
	}
	if err != nil {
		return false, wrap(err, "get")
	}
	cur := ""
	if l.Spec.HolderIdentity != nil {
		cur = *l.Spec.HolderIdentity
	}
	if cur != "" && cur != holder && !expired(l, o.Clock.Now()) {
		return false, nil
	}
	l.Spec.HolderIdentity = &holder
	l.Spec.LeaseDurationSeconds = o.secs()
	l.Spec.AcquireTime = &now
	l.Spec.RenewTime = &now
	if _, err = leases.Update(ctx, l, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, wrap(err, "update")
	}
	return true, nil
}

func expired(l *coordv1.Lease, now time.Time) bool {
	if l.Spec.RenewTime == nil {
		return true
	}
	d := DefaultDuration
	if l.Spec.LeaseDurationSeconds != nil {
		d = time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second
	}
	return now.After(l.Spec.RenewTime.Add(d))
}

func wrap(err error, op string) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("lease %s: %w", op, err)
}

func (h *Held) renewLoop(ctx context.Context) {
	defer close(h.done)
	t := time.NewTicker(h.opts.RenewEvery)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
			if err := h.renew(ctx); err != nil {
				if ctx.Err() == nil {
					h.cancel(fmt.Errorf("%w: %w", ErrLost, err))
				}
				return
			}
		}
	}
}

func (h *Held) renew(ctx context.Context) error {
	leases := h.client.CoordinationV1().Leases(h.ns)
	l, err := leases.Get(ctx, h.opts.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != h.holder {
		return errors.New("holder changed")
	}
	now := metav1.NewMicroTime(h.opts.Clock.Now())
	l.Spec.RenewTime = &now
	_, err = leases.Update(ctx, l, metav1.UpdateOptions{})
	return err
}

// Release stops renewal and deletes the Lease if it is still ours. If deletion
// is forbidden it clears the holder instead.
func (h *Held) Release() {
	h.once.Do(func() {
		close(h.stop)
		<-h.done
		h.cancel(nil)
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		leases := h.client.CoordinationV1().Leases(h.ns)
		l, err := leases.Get(ctx, h.opts.Name, metav1.GetOptions{})
		if err != nil || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != h.holder {
			return
		}
		err = leases.Delete(ctx, h.opts.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &l.UID, ResourceVersion: &l.ResourceVersion},
		})
		if apierrors.IsForbidden(err) {
			l.Spec.HolderIdentity = nil
			_, _ = leases.Update(ctx, l, metav1.UpdateOptions{})
		}
	})
}
