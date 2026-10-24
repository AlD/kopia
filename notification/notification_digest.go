package notification

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	stderrors "errors"
	"os"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/grpcapi"
	"github.com/kopia/kopia/notification/notifydata"
	"github.com/kopia/kopia/notification/notifyprofile"
	"github.com/kopia/kopia/notification/notifytemplate"
	"github.com/kopia/kopia/notification/sender"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/manifest"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
)

const (
	notificationDigestKeySize    = 32
	notificationDigestBlobID     = "kopia.notification"
	notificationDigestKeyPurpose = "notification digest"
	maxQueuedEventsPerProfile    = 1000
)

//nolint:gochecknoglobals
var (
	notificationDigestAEADExtraData = []byte("notification-digest")
	digestMutex                     sync.Mutex
)

// QueuedNotification represents a single notification event queued for a digest.
type QueuedNotification struct {
	EventTime     time.Time                        `json:"eventTime"`
	Hostname      string                           `json:"hostname"`
	TemplateName  string                           `json:"templateName"`
	Severity      Severity                         `json:"severity"`
	EventArgsType grpcapi.NotificationEventArgType `json:"eventArgsType"`
	EventArgsJSON json.RawMessage                  `json:"eventArgs"`
}

// ProfileDigestState holds the digest window and queued notifications for a single profile.
type ProfileDigestState struct {
	WindowStart  time.Time            `json:"windowStart"`
	NextSendTime time.Time            `json:"nextSendTime"`
	Events       []QueuedNotification `json:"events,omitempty"`
}

// DigestState persists queued notifications across all digest-enabled profiles.
type DigestState struct {
	Profiles map[string]*ProfileDigestState `json:"profiles"`
}

func getDigestAES256GCM(rep repo.DirectRepository) (cipher.AEAD, error) {
	k, err := rep.DeriveKey(notificationDigestKeyPurpose, notificationDigestKeySize)
	if err != nil {
		return nil, errors.Wrap(err, "unable to derive key for encrypting notification digest blob")
	}

	c, err := aes.NewCipher(k)
	if err != nil {
		return nil, errors.Wrap(err, "unable to create AES-256 cipher")
	}

	//nolint:wrapcheck
	return cipher.NewGCM(c)
}

func getDigestStateLocked(ctx context.Context, rep repo.DirectRepository) (*DigestState, error) {
	var tmp gather.WriteBuffer
	defer tmp.Close()

	err := rep.BlobReader().GetBlob(ctx, notificationDigestBlobID, 0, -1, &tmp)
	if errors.Is(err, blob.ErrBlobNotFound) {
		return &DigestState{
			Profiles: map[string]*ProfileDigestState{},
		}, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "error reading notification digest blob")
	}

	c, err := getDigestAES256GCM(rep)
	if err != nil {
		return nil, errors.Wrap(err, "unable to get cipher")
	}

	v := tmp.ToByteSlice()
	if len(v) < c.NonceSize() {
		return nil, errors.New("invalid notification digest blob")
	}

	j, err := c.Open(nil, v[:c.NonceSize()], v[c.NonceSize():], notificationDigestAEADExtraData)
	if err != nil {
		return nil, errors.Wrap(err, "unable to decrypt notification digest blob")
	}

	s := &DigestState{}
	if err := json.Unmarshal(j, s); err != nil {
		return nil, errors.Wrap(err, "malformed notification digest blob")
	}

	if s.Profiles == nil {
		s.Profiles = map[string]*ProfileDigestState{}
	}

	return s, nil
}

func setDigestStateLocked(ctx context.Context, rep repo.DirectRepository, s *DigestState) error {
	v, err := json.Marshal(s)
	if err != nil {
		return errors.Wrap(err, "unable to serialize notification digest state")
	}

	c, err := getDigestAES256GCM(rep)
	if err != nil {
		return errors.Wrap(err, "unable to get cipher")
	}

	nonce := make([]byte, c.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return errors.Wrap(err, "unable to initialize nonce")
	}

	result := append([]byte(nil), nonce...)
	ciphertext := c.Seal(result, nonce, v, notificationDigestAEADExtraData)

	if dw, ok := rep.(repo.DirectRepositoryWriter); ok {
		return errors.Wrap(
			dw.BlobStorage().PutBlob(ctx, notificationDigestBlobID, gather.FromSlice(ciphertext), blob.PutOptions{}),
			"unable to write notification digest blob",
		)
	}

	err = repo.DirectWriteSession(ctx, rep, repo.WriteSessionOptions{
		Purpose: "notificationDigest",
	}, func(ctx context.Context, dw repo.DirectRepositoryWriter) error {
		return errors.Wrap(
			dw.BlobStorage().PutBlob(ctx, notificationDigestBlobID, gather.FromSlice(ciphertext), blob.PutOptions{}),
			"unable to write notification digest blob",
		)
	})

	return errors.Wrap(err, "unable to persist notification digest state")
}

func queueNotificationsForProfiles(
	ctx context.Context,
	rep repo.Repository,
	profiles []notifyprofile.Config,
	templateName string,
	eventArgs notifydata.TypedEventArgs,
	sev Severity,
) error {
	dr, ok := rep.(repo.DirectRepository)
	if !ok {
		return errors.New("repository does not support direct digest storage")
	}

	jsonData, err := json.Marshal(eventArgs)
	if err != nil {
		return errors.Wrap(err, "unable to marshal event args for digest")
	}

	now := clock.Now()

	h, _ := os.Hostname()
	if h == "" {
		h = "unknown hostname"
	}

	digestMutex.Lock()
	defer digestMutex.Unlock()

	state, err := getDigestStateLocked(ctx, dr)
	if err != nil {
		return err
	}

	ev := QueuedNotification{
		EventTime:     now,
		Hostname:      h,
		TemplateName:  templateName,
		Severity:      sev,
		EventArgsType: eventArgs.EventArgsType(),
		EventArgsJSON: jsonData,
	}

	for _, p := range profiles {
		ps := state.Profiles[p.ProfileName]
		if ps == nil {
			ps = &ProfileDigestState{
				WindowStart:  now.Add(-p.DigestInterval),
				NextSendTime: now.Add(p.DigestInterval),
			}
			state.Profiles[p.ProfileName] = ps
		} else {
			if ps.WindowStart.IsZero() {
				ps.WindowStart = now.Add(-p.DigestInterval)
			}

			if ps.NextSendTime.IsZero() {
				ps.NextSendTime = now.Add(p.DigestInterval)
			}
		}

		ps.Events = append(ps.Events, ev)
		if len(ps.Events) > maxQueuedEventsPerProfile {
			ps.Events = ps.Events[len(ps.Events)-maxQueuedEventsPerProfile:]
		}
	}

	return setDigestStateLocked(ctx, dr, state)
}

// TimeToAttemptNextDigest returns the earliest time when a notification digest is due to be sent.
// Returns zero time if no profiles have digest enabled.
func TimeToAttemptNextDigest(ctx context.Context, rep repo.DirectRepository) (time.Time, error) {
	profiles, err := notifyprofile.ListProfiles(ctx, rep)
	if err != nil {
		return time.Time{}, errors.Wrap(err, "unable to list notification profiles")
	}

	digestMutex.Lock()
	defer digestMutex.Unlock()

	state, err := getDigestStateLocked(ctx, rep)
	if err != nil {
		return time.Time{}, err
	}

	now := clock.Now()
	changed := false
	activeDigestProfiles := map[string]bool{}

	var earliest time.Time

	for _, p := range profiles {
		if p.DigestInterval <= 0 {
			continue
		}

		activeDigestProfiles[p.ProfileName] = true

		ps := state.Profiles[p.ProfileName]
		if ps == nil {
			ps = &ProfileDigestState{
				WindowStart:  now,
				NextSendTime: now.Add(p.DigestInterval),
			}
			state.Profiles[p.ProfileName] = ps
			changed = true
		} else {
			if ps.WindowStart.IsZero() {
				ps.WindowStart = now
				changed = true
			}

			expectedNext := ps.WindowStart.Add(p.DigestInterval)
			if ps.NextSendTime.IsZero() || expectedNext.Before(ps.NextSendTime) {
				ps.NextSendTime = expectedNext
				changed = true
			}
		}

		if earliest.IsZero() || ps.NextSendTime.Before(earliest) {
			earliest = ps.NextSendTime
		}
	}

	for name := range state.Profiles {
		if !activeDigestProfiles[name] {
			delete(state.Profiles, name)

			changed = true
		}
	}

	if changed {
		if err := setDigestStateLocked(ctx, rep, state); err != nil {
			log(ctx).Warnw("unable to persist notification digest schedule", "err", err)
		}
	}

	return earliest, nil
}

// FlushDueDigests sends digest notifications for all profiles whose digest interval has elapsed.
func FlushDueDigests(ctx context.Context, rep repo.Repository, opt notifytemplate.Options) error {
	return FlushDigests(ctx, rep, "", false, opt)
}

// FlushDigests flushes pending digest notifications.
// If profileName is specified, only that profile is considered.
// If force is true, the digest is sent immediately regardless of whether NextSendTime has been reached.
func FlushDigests(ctx context.Context, rep repo.Repository, profileName string, force bool, opt notifytemplate.Options) error {
	dr, ok := rep.(repo.DirectRepository)
	if !ok {
		return errors.New("repository does not support direct digest access")
	}

	if err := dr.Refresh(ctx); err != nil {
		log(ctx).Debugw("unable to refresh repository before flushing digests", "err", err)
	}

	profiles, err := notifyprofile.ListProfiles(ctx, dr)
	if err != nil {
		return errors.Wrap(err, "unable to list notification profiles")
	}

	now := clock.Now()

	var resultErr error

	found := false

	for _, p := range profiles {
		if profileName != "" && p.ProfileName != profileName {
			continue
		}

		found = true

		if p.DigestInterval <= 0 {
			continue
		}

		if err := flushSingleProfileDigest(ctx, dr, p, now, force, opt); err != nil {
			resultErr = stderrors.Join(resultErr, errors.Wrapf(err, "profile %q", p.ProfileName))
		}
	}

	if profileName != "" && !found {
		return notifyprofile.ErrNotFound
	}

	return resultErr
}

func flushSingleProfileDigest(
	ctx context.Context,
	dr repo.DirectRepository,
	p notifyprofile.Config,
	now time.Time,
	force bool,
	opt notifytemplate.Options,
) error {
	digestMutex.Lock()

	state, err := getDigestStateLocked(ctx, dr)
	if err != nil {
		digestMutex.Unlock()
		return err
	}

	ps := state.Profiles[p.ProfileName]
	if ps == nil {
		ps = &ProfileDigestState{
			WindowStart:  now.Add(-p.DigestInterval),
			NextSendTime: now.Add(p.DigestInterval),
		}
		state.Profiles[p.ProfileName] = ps
	}

	if !force && !ps.NextSendTime.IsZero() && now.Before(ps.NextSendTime) {
		digestMutex.Unlock()
		return nil
	}

	windowStart := ps.WindowStart
	if windowStart.IsZero() {
		windowStart = now.Add(-p.DigestInterval)
	}

	windowEnd := now
	events := slices.Clone(ps.Events)
	numFlushed := len(events)

	digestMutex.Unlock()

	digestStatus, sev, err := buildDigestStatus(ctx, dr, p, windowStart, windowEnd, events)
	if err != nil {
		return errors.Wrap(err, "unable to build digest status")
	}

	if digestStatus.HasContent() {
		s, err := sender.GetSender(ctx, p.ProfileName, p.MethodConfig.Type, p.MethodConfig.Config)
		if err != nil {
			return errors.Wrap(err, "unable to create sender for digest")
		}

		if err := SendTo(ctx, dr, s, notifytemplate.DigestReport, digestStatus, sev, opt); err != nil {
			return errors.Wrap(err, "unable to send digest notification")
		}
	}

	digestMutex.Lock()
	defer digestMutex.Unlock()

	state, err = getDigestStateLocked(ctx, dr)
	if err != nil {
		return err
	}

	ps = state.Profiles[p.ProfileName]
	if ps == nil {
		ps = &ProfileDigestState{}
		state.Profiles[p.ProfileName] = ps
	}

	if numFlushed >= len(ps.Events) {
		ps.Events = nil
	} else {
		ps.Events = ps.Events[numFlushed:]
	}

	ps.WindowStart = windowEnd
	ps.NextSendTime = windowEnd.Add(p.DigestInterval)

	return setDigestStateLocked(ctx, dr, state)
}

type sourceStartKey struct {
	source    snapshot.SourceInfo
	startTime int64
}

func buildDigestStatus(
	ctx context.Context,
	rep repo.Repository,
	p notifyprofile.Config,
	windowStart, windowEnd time.Time,
	events []QueuedNotification,
) (notifydata.DigestStatus, Severity, error) {
	digest := notifydata.DigestStatus{
		WindowStart:            windowStart,
		WindowEnd:              windowEnd,
		IncludeSilentSnapshots: p.IncludeSilentSnapshots,
	}

	maxSev := SeverityReport

	notifiedIDs := map[manifest.ID]bool{}
	notifiedBySourceStart := map[sourceStartKey]bool{}
	sourcesWithActivity := map[snapshot.SourceInfo]bool{}

	for _, ev := range events {
		if ev.Severity > maxSev {
			maxSev = ev.Severity
		}

		args, err := notifydata.UnmarshalEventArgs(ev.EventArgsJSON, ev.EventArgsType)
		if err != nil {
			log(ctx).Warnw("unable to unmarshal queued notification event", "err", err)
			continue
		}

		switch v := args.(type) {
		case *notifydata.MultiSnapshotStatus:
			for _, mwe := range v.Snapshots {
				digest.NotifiedSnapshots = append(digest.NotifiedSnapshots, mwe)
				sourcesWithActivity[mwe.Manifest.Source] = true

				if mwe.Manifest.ID != "" {
					notifiedIDs[mwe.Manifest.ID] = true
				}

				notifiedBySourceStart[sourceStartKey{
					source:    mwe.Manifest.Source,
					startTime: int64(mwe.Manifest.StartTime),
				}] = true
			}

		case *notifydata.ErrorInfo:
			digest.Errors = append(digest.Errors, notifydata.DigestErrorEntry{
				Hostname:  ev.Hostname,
				EventTime: ev.EventTime,
				ErrorInfo: v,
			})
		}
	}

	if p.IncludeSilentSnapshots {
		if err := populateSilentSnapshotsAndMissingSources(
			ctx,
			rep,
			windowStart,
			windowEnd,
			notifiedIDs,
			notifiedBySourceStart,
			sourcesWithActivity,
			&digest,
		); err != nil {
			return digest, maxSev, err
		}
	}

	switch digest.OverallStatusCode() {
	case notifydata.StatusCodeFatal:
		if maxSev < SeverityError {
			maxSev = SeverityError
		}
	case notifydata.StatusCodeWarnings:
		if maxSev < SeverityWarning {
			maxSev = SeverityWarning
		}
	}

	return digest, maxSev, nil
}

func collectKnownDigestSources(
	ctx context.Context,
	rep repo.Repository,
	sourcesWithActivity map[snapshot.SourceInfo]bool,
) (map[snapshot.SourceInfo]bool, error) {
	knownSources := map[snapshot.SourceInfo]bool{}

	snapshotSources, err := snapshot.ListSources(ctx, rep)
	if err != nil {
		return nil, errors.Wrap(err, "unable to list snapshot sources")
	}

	for _, src := range snapshotSources {
		knownSources[src] = true
	}

	policies, err := policy.ListPolicies(ctx, rep)
	if err != nil {
		return nil, errors.Wrap(err, "unable to list policies")
	}

	for _, pol := range policies {
		target := pol.Target()
		if target.Path != "" && target.Host != "" && target.UserName != "" {
			knownSources[target] = true
		}
	}

	for src := range sourcesWithActivity {
		if src.Path != "" && src.Host != "" && src.UserName != "" {
			knownSources[src] = true
		}
	}

	return knownSources, nil
}

func inspectSourceForDigest(
	ctx context.Context,
	rep repo.Repository,
	src snapshot.SourceInfo,
	windowStart, windowEnd time.Time,
	notifiedIDs map[manifest.ID]bool,
	notifiedBySourceStart map[sourceStartKey]bool,
	sourcesWithActivity map[snapshot.SourceInfo]bool,
	digest *notifydata.DigestStatus,
) {
	snaps, err := snapshot.ListSnapshots(ctx, rep, src)
	if err != nil {
		log(ctx).Warnw("unable to list snapshots for source", "source", src, "err", err)
		return
	}

	snaps = snapshot.SortByTime(snaps, false)

	for i, m := range snaps {
		snapTime := m.EndTime.ToTime()
		if m.EndTime == 0 {
			snapTime = m.StartTime.ToTime()
		}

		if snapTime.Before(windowStart) || snapTime.After(windowEnd) {
			continue
		}

		sourcesWithActivity[src] = true

		key := sourceStartKey{
			source:    m.Source,
			startTime: int64(m.StartTime),
		}

		if notifiedIDs[m.ID] || notifiedBySourceStart[key] {
			continue
		}

		mwe := &notifydata.ManifestWithError{
			Manifest: *m,
		}
		if i > 0 {
			mwe.Previous = snaps[i-1]
		}

		digest.SilentSnapshots = append(digest.SilentSnapshots, mwe)
	}

	if sourcesWithActivity[src] {
		return
	}

	if eff, _, _, err := policy.GetEffectivePolicy(ctx, rep, src); err == nil && eff.SchedulingPolicy.Manual {
		return
	}

	var lastTime *time.Time

	if len(snaps) > 0 {
		t := snaps[len(snaps)-1].StartTime.ToTime().UTC().Truncate(time.Second)
		lastTime = &t
	}

	digest.MissingSources = append(digest.MissingSources, notifydata.MissingSourceStatus{
		Source:           src,
		LastSnapshotTime: lastTime,
	})
}

func populateSilentSnapshotsAndMissingSources(
	ctx context.Context,
	rep repo.Repository,
	windowStart, windowEnd time.Time,
	notifiedIDs map[manifest.ID]bool,
	notifiedBySourceStart map[sourceStartKey]bool,
	sourcesWithActivity map[snapshot.SourceInfo]bool,
	digest *notifydata.DigestStatus,
) error {
	knownSources, err := collectKnownDigestSources(ctx, rep, sourcesWithActivity)
	if err != nil {
		return err
	}

	for src := range knownSources {
		inspectSourceForDigest(
			ctx,
			rep,
			src,
			windowStart,
			windowEnd,
			notifiedIDs,
			notifiedBySourceStart,
			sourcesWithActivity,
			digest,
		)
	}

	sort.Slice(digest.MissingSources, func(i, j int) bool {
		return digest.MissingSources[i].Source.String() < digest.MissingSources[j].Source.String()
	})

	return nil
}
