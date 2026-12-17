package manager

import (
	"context"
	"time"

	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// The repository owns the MySQL transaction and its row lock. The callback
// runs only in the Manager owner; Load and Save join that same transaction.
type atomicStateStore interface {
	WithState(context.Context, *statemodel.State, func() error) error
}

// A short database lease prevents duplicate background maintenance from
// invalidating every active instance's domain cache on each idle timer tick.
type backgroundStateStore interface {
	WithBackgroundState(context.Context, *statemodel.State, func() error) (bool, error)
}

func (m *Manager) withBackgroundState(ctx context.Context, operation func() error) (bool, error) {
	storage, leased := m.store.(backgroundStateStore)
	if !leased {
		return true, m.withState(ctx, operation)
	}
	before, err := m.copyStateForRollback()
	if err != nil {
		return false, err
	}
	executed, err := storage.WithBackgroundState(ctx, &m.state, operation)
	if err != nil {
		m.state = before
	}
	return executed, err
}

func (m *Manager) withState(ctx context.Context, operation func() error) error {
	storage, atomic := m.store.(atomicStateStore)
	if !atomic {
		return operation()
	}
	before, err := m.copyStateForRollback()
	if err != nil {
		return err
	}
	if err := storage.WithState(ctx, &m.state, operation); err != nil {
		m.state = before
		return err
	}
	return nil
}

func (m *Manager) usesAtomicState() bool {
	_, atomic := m.store.(atomicStateStore)
	return atomic
}

// scheduleCommittedPublications schedules independent copies of messages after the transaction commits.
func (m *Manager) scheduleCommittedPublications() {
	m.queuePublications()
	m.queueNotifications(time.Now().UTC())
}

func (m *Manager) releaseLocalRequestState(req *runtimev1alpha1.Request) {
	if req.Resource == "_publication" {
		delete(m.inFlight, req.Id)
	}
}

// handleRequestState dispatches one request. With deferSave the caller owns the
// single save for the group; a failed save restores the group's start state.
func (m *Manager) handleRequestState(req *runtimev1alpha1.Request, expected *uint64, deferSave bool) (*runtimev1alpha1.Response, bool, error) {
	var before statemodel.State
	rollback := requestNeedsRollback(req)
	if rollback {
		var err error
		before, err = m.copyStateForRollback()
		if err != nil {
			return resources.Failure(500, "state copy failed"), false, nil
		}
	}
	response, mutated := m.dispatchRequest(req, expected)
	if rollback && response.Error != "" && !mutated {
		m.state = before
	}
	if mutated && !deferSave {
		if err := m.store.Save("manager", m.state); err != nil {
			m.state = before
			return &runtimev1alpha1.Response{}, false, err
		}
	}
	return response, mutated, nil
}
