package notification_test

import (
	"context"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/notification"
	"github.com/kopia/kopia/notification/notifydata"
	"github.com/kopia/kopia/notification/notifyprofile"
	"github.com/kopia/kopia/notification/notifytemplate"
	"github.com/kopia/kopia/notification/sender"
	"github.com/kopia/kopia/notification/sender/testsender"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
)

func TestNotificationDigest_QueueAndFlushWithSilentSnapshots(t *testing.T) {
	t.Parallel()

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	var messages []*sender.Message

	ctx = testsender.CaptureMessagesWithHandler(ctx, func(msg *sender.Message) error {
		messages = append(messages, msg)
		return nil
	})

	now := clock.Now()
	oldSnapTime := now.Add(-48 * time.Hour)

	srcNotified := snapshot.SourceInfo{UserName: "root", Host: "host1", Path: "/etc"}
	srcSilent := snapshot.SourceInfo{UserName: "root", Host: "host2", Path: "/var"}
	srcMissingWithOldSnap := snapshot.SourceInfo{UserName: "root", Host: "host3", Path: "/home"}
	srcMissingPolicyOnly := snapshot.SourceInfo{UserName: "root", Host: "host4", Path: "/opt"}
	srcManualArchived := snapshot.SourceInfo{UserName: "root", Host: "retired-host", Path: "/"}

	var notifiedManID snapshot.Manifest

	// Set up profiles, policies, and snapshots in the repository.
	require.NoError(t, repo.WriteSession(ctx, env.Repository, repo.WriteSessionOptions{Purpose: "setup"}, func(ctx context.Context, w repo.RepositoryWriter) error {
		// Profile with 24h digest and MinSeverity=Warning + IncludeSilentSnapshots=true
		require.NoError(t, notifyprofile.SaveProfile(ctx, w, notifyprofile.Config{
			ProfileName: "daily-digest",
			MethodConfig: sender.MethodConfig{
				Type: testsender.ProviderType,
				Config: &testsender.Options{
					Format: sender.FormatPlainText,
				},
			},
			MinSeverity:            notification.SeverityWarning,
			DigestInterval:         24 * time.Hour,
			IncludeSilentSnapshots: true,
		}))

		// Historical snapshot for srcMissingWithOldSnap (outside current 24h window)
		_, err := snapshot.SaveSnapshot(ctx, w, &snapshot.Manifest{
			Source:    srcMissingWithOldSnap,
			StartTime: fs.UTCTimestampFromTime(oldSnapTime.Add(-time.Minute)),
			EndTime:   fs.UTCTimestampFromTime(oldSnapTime),
			RootEntry: &snapshot.DirEntry{
				DirSummary: &fs.DirectorySummary{
					TotalFileCount: 10,
					TotalFileSize:  1024,
				},
			},
		})
		require.NoError(t, err)

		// Policy-only source that never had a snapshot
		require.NoError(t, policy.SetPolicy(ctx, w, srcMissingPolicyOnly, &policy.Policy{}))

		// Archived/retired source with old snapshot and host-level --manual policy (must NOT be reported as missing)
		_, err = snapshot.SaveSnapshot(ctx, w, &snapshot.Manifest{
			Source:    srcManualArchived,
			StartTime: fs.UTCTimestampFromTime(oldSnapTime.Add(-time.Minute)),
			EndTime:   fs.UTCTimestampFromTime(oldSnapTime),
			RootEntry: &snapshot.DirEntry{
				DirSummary: &fs.DirectorySummary{
					TotalFileCount: 5,
					TotalFileSize:  512,
				},
			},
		})
		require.NoError(t, err)
		require.NoError(t, policy.SetManual(ctx, w, snapshot.SourceInfo{Host: srcManualArchived.Host}))

		// Snapshot for srcNotified (has warning -> matches MinSeverity=Warning)
		notifiedMan := &snapshot.Manifest{
			Source:    srcNotified,
			StartTime: fs.UTCTimestampFromTime(now.Add(-2 * time.Minute)),
			EndTime:   fs.UTCTimestampFromTime(now.Add(-time.Minute)),
			RootEntry: &snapshot.DirEntry{
				DirSummary: &fs.DirectorySummary{
					TotalFileCount:    50,
					TotalFileSize:     4096,
					IgnoredErrorCount: 1,
				},
			},
		}
		_, err = snapshot.SaveSnapshot(ctx, w, notifiedMan)
		require.NoError(t, err)

		notifiedManID = *notifiedMan

		// Snapshot for srcSilent (succeeded cleanly -> SeverityReport < MinSeverity=Warning)
		silentMan := &snapshot.Manifest{
			Source:    srcSilent,
			StartTime: fs.UTCTimestampFromTime(now.Add(-2 * time.Minute)),
			EndTime:   fs.UTCTimestampFromTime(now.Add(-time.Minute)),
			RootEntry: &snapshot.DirEntry{
				DirSummary: &fs.DirectorySummary{
					TotalFileCount: 100,
					TotalFileSize:  8192,
				},
			},
		}
		_, err = snapshot.SaveSnapshot(ctx, w, silentMan)
		require.NoError(t, err)

		return nil
	}))

	// 1. Send notification for srcSilent (SeverityReport < MinSeverity=Warning -> ignored, will be picked up as silent snapshot)
	notification.Send(ctx, env.Repository, "snapshot-report", notifydata.MultiSnapshotStatus{
		Snapshots: []*notifydata.ManifestWithError{
			{
				Manifest: snapshot.Manifest{Source: srcSilent},
			},
		},
	}, notification.SeverityReport, notifytemplate.DefaultOptions)

	// 2. Send notification for srcNotified (SeverityWarning >= MinSeverity=Warning -> queued in digest)
	notification.Send(ctx, env.Repository, "snapshot-report", notifydata.MultiSnapshotStatus{
		Snapshots: []*notifydata.ManifestWithError{
			{
				Manifest: notifiedManID,
			},
		},
	}, notification.SeverityWarning, notifytemplate.DefaultOptions)

	// 3. Send generic-error notification (SeverityError >= MinSeverity=Warning -> queued in digest)
	notification.Send(ctx, env.Repository, "generic-error",
		notifydata.NewErrorInfo("Maintenance", "Full Maintenance", now.Add(-time.Minute), now, errors.New("disk full")),
		notification.SeverityError,
		notifytemplate.DefaultOptions)

	// Nothing should have been sent yet because DigestInterval is 24h!
	require.Empty(t, messages)

	// FlushDueDigests without force should also not send yet because 24h have not elapsed.
	require.NoError(t, notification.FlushDueDigests(ctx, env.Repository, notifytemplate.DefaultOptions))
	require.Empty(t, messages)

	// Force-flush the digest now.
	require.NoError(t, notification.FlushDigests(ctx, env.Repository, "daily-digest", true, notifytemplate.DefaultOptions))
	require.Len(t, messages, 1)

	msg := messages[0]
	require.Equal(t, notification.SeverityError, msg.Severity)
	require.Contains(t, msg.Subject, "Kopia Digest: 1 error, 1 warning, 1 snapshot succeeded, 2 sources without snapshot")
	require.Contains(t, msg.Body, "=== Errors (1) ===")
	require.Contains(t, msg.Body, "Full Maintenance")
	require.Contains(t, msg.Body, "disk full")
	require.Contains(t, msg.Body, "=== Notified Snapshots (1) ===")
	require.Contains(t, msg.Body, "root@host1:/etc")
	require.Contains(t, msg.Body, "=== Snapshots Without Notifications (1) ===")
	require.Contains(t, msg.Body, "root@host2:/var")
	require.Contains(t, msg.Body, "=== Sources Without Snapshots in Period (2) ===")
	require.Contains(t, msg.Body, "root@host3:/home")
	require.Contains(t, msg.Body, "root@host4:/opt (Last snapshot: never)")
	require.NotContains(t, msg.Body, "retired-host")
}
