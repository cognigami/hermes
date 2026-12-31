package controller

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"
)

// LifetimeCanceled observes the controller's existing cancellation lifetime.
// It grants no shutdown control and does not observe the earlier closing gate.
func (c *Controller) LifetimeCanceled() bool {
	return c.lifetime.Err() != nil
}

// Transfers are Go handlers, not OS children. Authority close first prevents
// new handlers, cancels their IO, and joins them before releasing the root lock.
func (c *Controller) beginArtifactTransfer(ctx context.Context) (context.Context, func(), error) {
	c.transferMu.Lock()
	if c.closing {
		c.transferMu.Unlock()
		return nil, nil, errors.New("controller authority closing")
	}
	c.transferWG.Add(1)
	c.transferMu.Unlock()
	derived, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.lifetime, cancel)
	var once sync.Once
	finish := func() { once.Do(func() { stop(); cancel(); c.transferWG.Done() }) }
	return derived, finish, nil
}

// finishOwnedCleanup is used only after the owner knows no child was started,
// Cmd.Start actually failed, or transfer IO returned with its scratch cleared.
// Carry that fact through ordinary metadata contention on the existing joined
// controller lifetime, not a short helper deadline or the canceled IO context.
// Authority Close still cancels and joins this work; interrupted writes retain
// their durable charges rather than manufacturing successful cleanup.
func (c *Controller) finishOwnedCleanup(ctx context.Context, cleanup func(context.Context) error) error {
	metadata, finish, err := c.beginArtifactTransfer(context.Background())
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		defer finish()
		err := cleanup(metadata)
		if err != nil {
			log.Printf("controller owned cleanup retained reservation: %v", err)
		}
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Match the existing owned-child cancellation join window. Expiry
		// is only a bounded caller return, never proof or dropped cleanup.
		select {
		case err := <-done:
			return err
		case <-time.After(100 * time.Millisecond):
			return errors.Join(ctx.Err(), errors.New("controller cleanup pending; reservation retained until metadata completion"))
		}
	}
}
