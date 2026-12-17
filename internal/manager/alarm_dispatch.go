package manager

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"xdts.io/mysql/internal/manager/alarm"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

const (
	// notificationPending is the status of a notification that has not been delivered or given up.
	notificationPending = "pending"
	// alarmNotificationLimit is how many notifications wait to be delivered; when there are more, the oldest go.
	alarmNotificationLimit = 1000
	// alarmNotificationRetryLimit is how many times a notification is tried again after it fails.
	alarmNotificationRetryLimit = 5
	// alarmNotificationMaxAge is how old a notification can be and still be worth delivering.
	alarmNotificationMaxAge = 24 * time.Hour
	// alarmNotificationClaimTTL is how long the claim of a notification holds. It is longer than the
	// longest delivery, so that no other Manager takes up what is being sent.
	alarmNotificationClaimTTL = 30 * time.Second
	// alarmRetryDelay is the wait after the first failure; it doubles with each, up to alarmRetryMaxDelay.
	alarmRetryDelay    = 5 * time.Second
	alarmRetryMaxDelay = 5 * time.Minute
	// alarmWorkers is how many notifications are delivered at once.
	alarmWorkers = 2
)

// notificationDelivery carries a notification worker's result back to the manager.
type notificationDelivery struct {
	Token      string        `json:"token"`
	Sent       bool          `json:"sent"`
	Retryable  bool          `json:"retryable"`
	RetryAfter time.Duration `json:"retry_after"`
	Code       string        `json:"code"`
}

// dropStaleNotifications removes the notifications that cannot be delivered, or are too old to be
// worth it. It reports whether it removed any.
func (m *Manager) dropStaleNotifications(now time.Time) bool {
	before := len(m.state.NotificationOutbox)
	m.state.NotificationOutbox = slices.DeleteFunc(m.state.NotificationOutbox, func(pending statemodel.AlarmNotification) bool {
		stale := pending.Receiver == nil || pending.Message == nil || pending.Status != notificationPending || pending.Message.At != nil && now.Sub(metav1.Time(pending.Message.At)) > alarmNotificationMaxAge
		if stale {
			slog.Warn("alarm notification dropped", slog.String("notification_id", pending.ID), slog.String("reason", "stale"), slog.Int("attempts", pending.Attempts))
		}
		return stale
	})
	return len(m.state.NotificationOutbox) != before
}

// queueNotifications hands the notifications that are due to the workers. A notification that a worker
// has is not handed over again. It belongs to the owner.
func (m *Manager) queueNotifications(now time.Time) {
	if m.notificationsInFlight == nil {
		m.notificationsInFlight = make(map[string]bool)
	}
	active := make(map[string]bool, len(m.state.NotificationOutbox))
	for _, pending := range m.state.NotificationOutbox {
		active[pending.ID] = true
	}
	for id := range m.notificationsInFlight {
		if !active[id] {
			delete(m.notificationsInFlight, id)
		}
	}
	for _, pending := range m.state.NotificationOutbox {
		if m.notificationsInFlight[pending.ID] || !notificationDue(pending, now) {
			continue
		}
		select {
		case m.notifications <- *pending.DeepCopy():
			m.notificationsInFlight[pending.ID] = true
		default:
			return
		}
	}
}

// runNotificationWorker delivers the notifications that the owner hands over, until ctx ends. It
// claims each from the owner first, so that the notification that is sent is the one that is kept, and
// reports the outcome back to it; the delivery itself is made outside the state transaction.
func (m *Manager) runNotificationWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case handed := <-m.notifications:
			if err := m.checkOwnership(ctx); err != nil {
				return
			}
			claimed, ready, err := m.claimNotification(ctx, handed.ID)
			if err != nil || !ready {
				m.finishNotification(ctx, handed.ID, nil)
				continue
			}
			result := m.alarmSender.Send(ctx, claimed.Receiver, claimed.Message)
			if ctx.Err() != nil {
				return
			}
			m.finishNotification(ctx, claimed.ID, &notificationDelivery{Token: claimed.DispatchToken, Sent: result.Sent, Retryable: result.Retryable, RetryAfter: result.RetryAfter, Code: result.Code})
		}
	}
}

func (m *Manager) claimNotification(ctx context.Context, id string) (statemodel.AlarmNotification, bool, error) {
	bounded, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	response, err := m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "_notify_claim", Id: id})
	if err != nil {
		return statemodel.AlarmNotification{}, false, err
	}
	if response.Status == 204 {
		return statemodel.AlarmNotification{}, false, nil
	}
	if response.Error != "" || response.Status != 200 {
		return statemodel.AlarmNotification{}, false, errors.New("notification claim unavailable")
	}
	var pending statemodel.AlarmNotification
	if json.Unmarshal(response.Body, &pending) != nil || pending.ID != id || !statemodel.ValidUUID(pending.DispatchToken) || pending.Receiver == nil || pending.Message == nil {
		return statemodel.AlarmNotification{}, false, errors.New("invalid notification claim")
	}
	return pending, true, nil
}

// finishNotification tells the owner what became of a delivery. With none, it only says that the
// worker has let go of the notification.
func (m *Manager) finishNotification(ctx context.Context, id string, delivery *notificationDelivery) {
	var body []byte
	if delivery != nil {
		body, _ = json.Marshal(delivery)
	}
	bounded, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	_, _ = m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "_notify_done", Id: id, Body: body})
}

// handleNotificationClaim claims the latest committed notification, not the value that a worker was
// handed. The claim, a token and a time, keeps the other Managers off it until it is completed or runs out.
func (m *Manager) handleNotificationClaim(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	now := time.Now().UTC()
	for i := range m.state.NotificationOutbox {
		pending := &m.state.NotificationOutbox[i]
		if pending.ID != req.Id {
			continue
		}
		if !notificationDue(*pending, now) || pending.Receiver == nil || pending.Message == nil {
			return &runtimev1alpha1.Response{Status: 204}, false
		}
		pending.DispatchToken = metav1.NewID()
		pending.DispatchUntil = now.Add(alarmNotificationClaimTTL)
		return resources.Success(200, *pending), true
	}
	return &runtimev1alpha1.Response{Status: 204}, false
}

// handleNotificationResult applies what became of a delivery: a notification that was delivered is
// done, one that failed for a reason that may pass is tried again later, and one that will not work, or
// has been tried enough, is given up. The result counts only for the claim that it was made under.
func (m *Manager) handleNotificationResult(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	delete(m.notificationsInFlight, req.Id)
	ok := resources.Success(200, &apiv1alpha1.OperationResult{Ok: true})
	if len(req.Body) == 0 {
		return ok, false
	}
	var result notificationDelivery
	if resources.DecodeStrict(req.Body, &result) != nil || !statemodel.ValidUUID(result.Token) {
		return resources.Failure(400, "invalid notification result"), false
	}
	for i := range m.state.NotificationOutbox {
		pending := &m.state.NotificationOutbox[i]
		if pending.ID != req.Id || pending.DispatchToken != result.Token {
			continue
		}
		name := ""
		if pending.Receiver != nil {
			name = pending.Receiver.Name
		}
		pending.Attempts++
		pending.DispatchToken, pending.DispatchUntil, pending.LastError = "", time.Time{}, result.Code
		switch {
		case result.Sent:
			slog.Info("alarm notification delivered", slog.String("notification_id", pending.ID), slog.String("receiver", name), slog.Int("attempts", pending.Attempts))
			m.state.NotificationOutbox = slices.Delete(m.state.NotificationOutbox, i, i+1)
		case !result.Retryable || pending.Attempts > pending.RetryLimit:
			slog.Warn("alarm notification given up", slog.String("notification_id", pending.ID), slog.String("receiver", name), slog.String("code", result.Code), slog.Int("attempts", pending.Attempts))
			m.state.NotificationOutbox = slices.Delete(m.state.NotificationOutbox, i, i+1)
		default:
			pending.NextAttemptAt = time.Now().UTC().Add(max(notificationRetryDelay(pending.Attempts), result.RetryAfter))
			slog.Warn("alarm notification failed", slog.String("notification_id", pending.ID), slog.String("receiver", name), slog.String("code", result.Code), slog.Int("attempts", pending.Attempts))
		}
		return ok, true
	}
	return ok, false
}

// newAlarmSender returns the sender of the notifications, which the workers of the Manager share.
func newAlarmSender() *alarm.Sender { return alarm.NewSender() }

// notificationRetryDelay returns the delay after consecutive failed deliveries.
func notificationRetryDelay(attempts int) time.Duration {
	delay := alarmRetryDelay
	for i := 1; i < attempts && delay < alarmRetryMaxDelay; i++ {
		delay *= 2
	}
	return min(delay, alarmRetryMaxDelay)
}

// notificationDue reports whether a notification is to be delivered now: it waits for no one, and
// no Manager holds a claim on it.
func notificationDue(pending statemodel.AlarmNotification, now time.Time) bool {
	if pending.Status != notificationPending || now.Before(pending.NextAttemptAt) {
		return false
	}
	return pending.DispatchUntil.IsZero() || !now.Before(pending.DispatchUntil)
}
