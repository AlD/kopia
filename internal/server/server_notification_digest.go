package server

import (
	"context"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/notification"
	"github.com/kopia/kopia/notification/notifytemplate"
	"github.com/kopia/kopia/repo"
)

const minDigestRetryInterval = time.Minute

type srvNotificationDigest struct {
	triggerChan chan struct{}
	closed      chan struct{}
	cancelCtx   context.CancelFunc
	srv         notificationDigestServerInterface
	wg          sync.WaitGroup
	dr          repo.DirectRepository

	mu sync.Mutex
	//+checklocks:mu
	cachedNextDigestTime time.Time
	//+checklocks:mu
	nextDigestNoEarlierThan time.Time
}

type notificationDigestServerInterface interface {
	refreshScheduler(reason string)
	notificationTemplateOptions() notifytemplate.Options
}

func (s *srvNotificationDigest) trigger() {
	s.beforeRun()

	select {
	case s.triggerChan <- struct{}{}:
	default:
	}
}

func (s *srvNotificationDigest) stop(ctx context.Context) {
	s.cancelCtx()

	close(s.closed)
	s.wg.Wait()

	userLog(ctx).Debug("notification digest manager stopped")
}

func (s *srvNotificationDigest) beforeRun() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cachedNextDigestTime = time.Time{}
}

func (s *srvNotificationDigest) afterFailedRun() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextDigestNoEarlierThan = clock.Now().Add(minDigestRetryInterval)
}

func (s *srvNotificationDigest) refresh(ctx context.Context, notify bool) {
	if notify {
		defer s.srv.refreshScheduler("notification digest schedule changed")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.refreshLocked(ctx); err != nil {
		userLog(ctx).Debugw("unable to refresh notification digest manager", "err", err)
	}
}

func (s *srvNotificationDigest) refreshLocked(ctx context.Context) error {
	ndt, err := notification.TimeToAttemptNextDigest(ctx, s.dr)
	if err != nil {
		return errors.Wrap(err, "unable to get next notification digest time")
	}

	if !ndt.IsZero() && ndt.Before(s.nextDigestNoEarlierThan) {
		ndt = s.nextDigestNoEarlierThan
	}

	s.cachedNextDigestTime = ndt

	return nil
}

func (s *srvNotificationDigest) nextDigestTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.cachedNextDigestTime
}

func maybeStartNotificationDigestManager(
	ctx context.Context,
	rep repo.Repository,
	srv notificationDigestServerInterface,
) *srvNotificationDigest {
	dr, ok := rep.(repo.DirectRepository)
	if !ok {
		return nil
	}

	if rep.ClientOptions().ReadOnly {
		return nil
	}

	dctx, cancel := context.WithCancel(ctx)

	m := srvNotificationDigest{
		triggerChan: make(chan struct{}, 1),
		closed:      make(chan struct{}),
		srv:         srv,
		cancelCtx:   cancel,
		dr:          dr,
	}

	m.wg.Add(1)

	userLog(ctx).Debug("starting notification digest manager")

	m.refresh(ctx, false)

	go func() {
		defer m.wg.Done()

		for {
			select {
			case <-m.triggerChan:
				userLog(ctx).Debug("flushing due notification digests")

				m.beforeRun()

				if err := notification.FlushDueDigests(dctx, dr, srv.notificationTemplateOptions()); err != nil {
					userLog(ctx).Warnw("notification digest flush failed", "err", err)
					m.afterFailedRun()
				}

				m.refresh(dctx, true)

			case <-m.closed:
				userLog(ctx).Debug("stopping notification digest manager")
				return
			}
		}
	}()

	return &m
}
