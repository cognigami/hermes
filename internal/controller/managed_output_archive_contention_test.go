package controller

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagedOutputArchiveBindingReadCancelsWhileMetadataConnectionHeld(t *testing.T) {
	for _, mode := range []string{"caller-cancel", "caller-deadline", "controller-close"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, _ := drGraph(t)
			request := managedArchiveRequest(t, owner)
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "caller-deadline" {
				var deadlineCancel context.CancelFunc
				parent, deadlineCancel = context.WithTimeout(parent, 100*time.Millisecond)
				defer deadlineCancel()
			}
			// Admit the same owned transfer the route holds BEFORE the read.
			operation, finish, err := f.c.BeginArtifactTransfer(parent, "")
			if err != nil {
				t.Fatal(err)
			}
			release := sync.OnceFunc(finish)
			defer release()
			held, err := f.c.db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close() // Must precede deferred resource-release metadata.
			entered := make(chan struct{})
			readDone := make(chan error, 1)
			var providerCalls atomic.Int32
			go func() {
				close(entered)
				_, _, readErr := f.c.managedOutputArchiveOwner(operation, request.Action)
				if readErr == nil {
					providerCalls.Add(1)
				}
				readDone <- readErr
			}()
			<-entered
			var closed chan error
			switch mode {
			case "caller-cancel":
				cancel()
			case "controller-close":
				closed = make(chan error, 1)
				go func() { closed <- f.c.Close() }()
			}
			// The connection remains held during this assertion. Releasing it
			// first would hide a cancellation-independent acquisition defect.
			select {
			case err = <-readDone:
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("binding read did not preserve cancellation", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("binding read outlived cancellation waiting for sole DB connection")
			}
			if providerCalls.Load() != 0 {
				t.Fatal("canceled binding reached provider")
			}
			if err = held.Close(); err != nil {
				t.Fatal(err)
			}
			release()
			if closed != nil {
				select {
				case err = <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("owned archive binding prevented controller Close join")
				}
			}
		})
	}
}
