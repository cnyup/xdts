package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

type pipelineModule struct {
	owner  *runtimeOwner
	config *runtimev1alpha1.PipelineConfig
}
type applyRequest struct {
	config *runtimev1alpha1.RuntimeConfig
	done   chan error
}

type reconcileResult struct {
	removed []string
	// drained are retired pipelines whose reports have all been handed to the
	// reporter, and undrained those for which that is still to be done.
	drained   []string
	undrained []string
	err       error
}
type supervisor struct {
	requests    chan applyRequest
	done        chan struct{}
	bootstrap   *corev1alpha1.NodeBootstrap
	storage     store.Interface
	bus         transport.Bus
	reports     *reporter
	metricEpoch string
	index       pipelineIndex
	// Only the supervisor mutates entries. Routing must remain available
	// while reconcile waits for in-flight batches to commit.
	mu       sync.RWMutex
	entries  map[string]pipelineModule
	lifetime context.Context
	desired  *runtimev1alpha1.RuntimeConfig
	// All pipelines share one slot for consistency checks.
	verifySlot *verifySlot
	// retiring are the pipelines a reconcile has removed whose reports are not yet
	// handed over. Until they are, the revision that removed them is not applied:
	// that revision's acknowledgement is what lets the manager delete the node.
	retiring map[string]bool
	// undrained is set when some retired pipeline still has reports to hand over.
	undrained bool
	// retry paces the retries the supervisor starts by itself.
	retry retryPolicy
}

func (s *supervisor) run(ctx context.Context) {
	defer close(s.done)
	s.lifetime = ctx
	defer func() {
		// Every child shares ctx. Stop all of them before joining any one.
		for _, entry := range s.entries {
			entry.owner.requestStop()
		}
		for _, entry := range s.entries {
			<-entry.owner.ownerDone
		}
	}()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case request := <-s.requests:
			s.desired = request.config
			request.done <- s.reconcileCurrent()
		case <-tick.C:
			s.checkHealth()
		}
	}
}

func (s *supervisor) apply(ctx context.Context, cfg *runtimev1alpha1.RuntimeConfig) error {
	request := applyRequest{config: cfg.DeepCopy(), done: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return transport.ErrClosed
	case s.requests <- request:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return transport.ErrClosed
	case err := <-request.done:
		return err
	}
}

func (s *supervisor) route(ctx context.Context, envelope *runtimev1alpha1.Envelope) error {
	s.mu.RLock()
	entry, ok := s.entries[envelope.PipelineId]
	s.mu.RUnlock()
	if !ok {
		return transport.ErrUnroutable
	}
	return entry.owner.submit(ctx, requestMessage{kind: "message", envelope: envelope}).err
}

func (s *supervisor) workerCount(ctx context.Context) int {
	s.mu.RLock()
	entries := maps.Clone(s.entries)
	s.mu.RUnlock()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	total := 0
	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		total += entry.owner.submit(ctx, requestMessage{kind: "module-state"}).workers
	}
	return total
}

func (s *supervisor) register(id string, entry pipelineModule) error {
	s.mu.Lock()
	s.entries[id] = entry
	s.mu.Unlock()
	delete(s.retiring, id)
	if !slices.Contains(s.index.IDs, id) {
		s.index.IDs = append(s.index.IDs, id)
	}
	return s.storage.Save("node/supervisor/index", s.index)
}

// Reconciliation belongs to the supervisor even if the caller stops waiting.
func (s *supervisor) reconcileCurrent() error {
	ctx, cancel := context.WithTimeout(s.lifetime, 2*time.Minute)
	defer cancel()
	result := s.reconcile(ctx, s.desired, maps.Clone(s.entries), slices.Clone(s.index.IDs))
	s.mu.Lock()
	for _, id := range result.removed {
		delete(s.entries, id)
		s.retiring[id] = true
	}
	s.mu.Unlock()
	for _, id := range result.drained {
		delete(s.retiring, id)
		s.index.IDs = slices.DeleteFunc(s.index.IDs, func(known string) bool { return known == id })
	}
	s.undrained = len(result.undrained) > 0
	return errors.Join(result.err, s.storage.Save("node/supervisor/index", s.index))
}

// reconcile brings the pipeline modules to cfg. It hands the revision to every
// pipeline first and only then waits for them, all at once: a pipeline that takes
// long to apply it - one that is stopping with batches it cannot yet commit to an
// unreachable target - must not hold back the pipelines behind it from even
// receiving the revision, nor the retirement of the pipelines the revision removes.
func (s *supervisor) reconcile(ctx context.Context, cfg *runtimev1alpha1.RuntimeConfig, entries map[string]pipelineModule, ids []string) *reconcileResult {
	result := &reconcileResult{}
	desired := make(map[string]bool)
	var applying []pipelineApply
	for _, pc := range cfg.Pipelines {
		id := pc.Pipeline.Id
		desired[id] = true
		if ctx.Err() != nil {
			result.err = errors.Join(result.err, ctx.Err())
			break
		}
		entry, exists := entries[id]
		if exists {
			select {
			case <-entry.owner.executionContext.Done():
				if err := entry.owner.stop(ctx); err != nil {
					result.err = errors.Join(result.err, err)
					continue
				}
				exists = false
			default:
			}
		}
		next := pipelineConfiguration(cfg, id)
		if !exists {
			scoped, err := pipelineStore(s.storage, id)
			if err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			owner, err := newRuntimeOwner(s.bootstrap, scoped, s.bus)
			if err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			owner.pipelineID = id
			owner.verifySlot = s.verifySlot
			owner.bindReporter(s.reports)
			if owner.state.MetricEpoch != s.metricEpoch {
				if len(owner.state.MetricStreams) != 0 || len(owner.state.MetricReservations) != 0 {
					result.err = errors.Join(result.err, errors.New("pipeline metric epoch differs from node epoch"))
					continue
				}
				owner.state.MetricEpoch = s.metricEpoch
			}
			if err := owner.installConfiguration(next); err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			owner.transition, err = owner.configurationEnvelope(ctx, next)
			if err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			owner.start(s.lifetime)
			entry = pipelineModule{owner: owner, config: pc.DeepCopy()}
		} else {
			kind := "message"
			envelope, err := entry.owner.configurationEnvelope(ctx, next)
			if err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			if proto.Equal(entry.config, pc) {
				kind = "revision"
			}
			if response := entry.owner.submit(ctx, requestMessage{kind: kind, envelope: envelope}); response.err != nil {
				result.err = errors.Join(result.err, response.err)
				continue
			}
			entry.config = pc.DeepCopy()
		}
		if err := s.register(id, entry); err != nil {
			result.err = errors.Join(result.err, err)
			continue
		}
		applying = append(applying, pipelineApply{id: id, owner: entry.owner})
	}
	joinApplied := s.waitAll(ctx, applying, cfg.Revision)
	if err := ctx.Err(); err != nil {
		// The round is over before anything was retired: the revision is not applied.
		if result.err == nil {
			result.err = err
		}
	} else {
		for id, entry := range entries {
			if desired[id] {
				continue
			}
			if err := entry.owner.stop(ctx); err != nil {
				result.err = errors.Join(result.err, err)
				continue
			}
			result.removed = append(result.removed, id)
		}
		s.drainRetired(ctx, result, desired, entries, ids, s.retiring)
	}
	result.err = errors.Join(result.err, joinApplied())
	return result
}

// pipelineApply is a pipeline module that has been handed a revision.
type pipelineApply struct {
	id    string
	owner *runtimeOwner
}

// waitAll waits for every module to apply revision, each in its own goroutine, and
// returns the function that joins them and reports what they found.
func (s *supervisor) waitAll(ctx context.Context, applying []pipelineApply, revision uint64) (join func() error) {
	failures := make([]error, len(applying))
	var group sync.WaitGroup
	for i, apply := range applying {
		group.Go(func() {
			if err := apply.owner.waitPipelineApplied(ctx, revision); err != nil {
				failures[i] = fmt.Errorf("pipeline %s: %w", apply.id, err)
			}
		})
	}
	return func() error {
		group.Wait()
		return errors.Join(failures...)
	}
}

// drainRetired hands the reports of the retired pipelines to the reporter. A
// pipeline that this reconcile removed, or that an earlier reconcile removed and
// could not finish with, belongs to the revision being applied: that revision
// is not applied until its reports are handed over, so a failure fails the
// reconcile and is retried. A pipeline retired long ago has nothing to do with the
// revision: its failure is logged, and retried, without holding the revision back.
func (s *supervisor) drainRetired(ctx context.Context, result *reconcileResult, desired map[string]bool, entries map[string]pipelineModule, ids []string, retiring map[string]bool) {
	for _, id := range ids {
		if desired[id] {
			continue
		}
		if _, exists := entries[id]; exists && !slices.Contains(result.removed, id) {
			continue
		}
		err := s.drainRetiredReports(ctx, id)
		if err == nil {
			result.drained = append(result.drained, id)
			continue
		}
		result.undrained = append(result.undrained, id)
		switch {
		case retiring[id] || slices.Contains(result.removed, id):
			result.err = errors.Join(result.err, fmt.Errorf("retired pipeline %s: %w", id, err))
		case ctx.Err() == nil:
			slog.Warn("retired pipeline reports not handed over", slog.String("pipeline_id", id), slog.Any("error", err))
		}
	}
}

// The wait for a module to apply a revision polls it, at first often and then less
// often: a module that needs long - the common case when it has batches to drain -
// is not asked a hundred times in the first few seconds, per module.
const (
	appliedPollMin = 20 * time.Millisecond
	appliedPollMax = 500 * time.Millisecond
)

func (s *supervisor) drainRetiredReports(ctx context.Context, id string) error {
	scoped, err := pipelineStore(s.storage, id)
	if err != nil {
		return err
	}
	owner, err := newRuntimeOwner(s.bootstrap, scoped, s.bus)
	if err != nil {
		return err
	}
	for key, job := range owner.state.Outbox {
		if !strings.HasPrefix(job.Route, "manager.") {
			continue
		}
		if err := s.reports.accept(ctx, []transport.Report{{Route: job.Route, Body: job.Body}}); err != nil {
			return err
		}
		delete(owner.state.Outbox, key)
		if err := owner.save(); err != nil {
			return err
		}
	}
	return nil
}

// checkHealth starts a reconcile of its own when a module has stopped, or when
// reports of retired pipelines are still to be handed over.
func (s *supervisor) checkHealth() {
	if s.desired == nil {
		return
	}
	switch action, pipeline, attempt := s.healthStep(time.Now()); action {
	case healthIdle:
		return
	case healthRestart:
		slog.Warn("pipeline module restarting", slog.String("pipeline_id", pipeline), slog.Int("attempt", attempt))
	case healthDrain:
		slog.Warn("retired pipeline reports retrying", slog.Int("attempt", attempt))
	}
	if err := s.reconcileCurrent(); err != nil {
		slog.Warn("pipeline reconciliation failed", slog.Any("error", err))
	}
}

// healthAction identifies the next supervisor action after a health check.
type healthAction int

const (
	healthIdle    healthAction = iota
	healthRestart              // a module has stopped
	healthDrain                // reports of retired pipelines are still to be handed over
)

// healthStep decides what the supervisor starts by itself, and records the attempt.
// Such retries are paced by s.retry: a module that fails again and again is not
// rebuilt, with all its stored state read and checked, every second.
func (s *supervisor) healthStep(now time.Time) (action healthAction, pipeline string, attempt int) {
	stopped, found := s.stoppedModule()
	switch {
	case !found && !s.undrained:
		s.retry.settle(now)
		return healthIdle, "", 0
	case !s.retry.due(now):
		return healthIdle, "", 0
	case found:
		return healthRestart, stopped, s.retry.start(now)
	default:
		return healthDrain, "", s.retry.start(now)
	}
}

// stoppedModule names a pipeline module whose owner has exited.
func (s *supervisor) stoppedModule() (string, bool) {
	for id, entry := range s.entries {
		select {
		case <-entry.owner.ownerDone:
			return id, true
		default:
		}
	}
	return "", false
}

// retryPolicy paces the retries of one owner: each attempt makes the next wait
// twice as long, from a second to a minute. A run of attempts is over once nothing
// has needed a retry for a minute, and the next failure starts again at a second.
type retryPolicy struct {
	attempts int
	last     time.Time
	next     time.Time
}

const (
	retryDelayMax    = time.Minute
	retryStableAfter = time.Minute
)

// due reports whether an attempt may start now.
func (p *retryPolicy) due(now time.Time) bool { return !now.Before(p.next) }

// start records an attempt and returns its number, from 1.
func (p *retryPolicy) start(now time.Time) int {
	p.attempts++
	p.last = now
	p.next = now.Add(min(time.Second<<min(p.attempts-1, 6), retryDelayMax))
	return p.attempts
}

// settle is called when nothing needs a retry.
func (p *retryPolicy) settle(now time.Time) {
	if p.attempts > 0 && now.Sub(p.last) >= retryStableAfter {
		*p = retryPolicy{}
	}
}

func (owner *runtimeOwner) waitPipelineApplied(ctx context.Context, revision uint64) error {
	return pollApplied(ctx, func(ctx context.Context) (bool, error) {
		result := owner.submit(ctx, requestMessage{kind: "module-state"})
		if result.err != nil {
			return false, result.err
		}
		return result.revision == revision && result.applied, nil
	})
}

func newSupervisor(cfg *corev1alpha1.NodeBootstrap, storage store.Interface, bus transport.Bus, reports *reporter, epoch string, known []string) (*supervisor, error) {
	s := &supervisor{requests: make(chan applyRequest), done: make(chan struct{}), bootstrap: cfg.DeepCopy(), storage: storage, bus: bus, reports: reports, metricEpoch: epoch, entries: make(map[string]pipelineModule), retiring: make(map[string]bool), verifySlot: new(verifySlot)}
	if _, err := storage.Load("node/supervisor/index", &s.index); err != nil {
		return nil, err
	}
	for _, id := range known {
		if !slices.Contains(s.index.IDs, id) {
			s.index.IDs = append(s.index.IDs, id)
		}
	}
	return s, nil
}

// pollApplied asks check until it reports true, with a pause that doubles from
// appliedPollMin to appliedPollMax.
func pollApplied(ctx context.Context, check func(context.Context) (bool, error)) error {
	delay := appliedPollMin
	for {
		done, err := check(ctx)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		pause := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			pause.Stop()
			return ctx.Err()
		case <-pause.C:
		}
		delay = nextPollDelay(delay)
	}
}

// nextPollDelay is the pause after one that was delay: twice as long, up to appliedPollMax.
func nextPollDelay(delay time.Duration) time.Duration { return min(delay*2, appliedPollMax) }
