package notifydata

import (
	"fmt"
	"strings"
	"time"

	"github.com/kopia/kopia/internal/grpcapi"
	"github.com/kopia/kopia/snapshot"
)

// MissingSourceStatus represents a known snapshot source that had no snapshots in the digest window.
type MissingSourceStatus struct {
	Source           snapshot.SourceInfo `json:"source"`
	LastSnapshotTime *time.Time          `json:"lastSnapshotTime,omitempty"`
}

// HasLastSnapshot returns true if a previous snapshot timestamp is available.
func (m MissingSourceStatus) HasLastSnapshot() bool {
	return m.LastSnapshotTime != nil && !m.LastSnapshotTime.IsZero()
}

// LastSnapshotTimestamp returns the truncated UTC timestamp of the last snapshot.
func (m MissingSourceStatus) LastSnapshotTimestamp() time.Time {
	if m.LastSnapshotTime == nil {
		return time.Time{}
	}

	return m.LastSnapshotTime.UTC().Truncate(time.Second)
}

// DigestErrorEntry represents a generic error notification collected during the digest window.
type DigestErrorEntry struct {
	Hostname  string     `json:"hostname"`
	EventTime time.Time  `json:"eventTime"`
	ErrorInfo *ErrorInfo `json:"errorInfo"`
}

// DigestStatus represents the aggregated status for a notification digest period.
type DigestStatus struct {
	WindowStart time.Time `json:"windowStart"`
	WindowEnd   time.Time `json:"windowEnd"`

	NotifiedSnapshots []*ManifestWithError `json:"notifiedSnapshots,omitempty"`
	Errors            []DigestErrorEntry   `json:"errors,omitempty"`

	IncludeSilentSnapshots bool                  `json:"includeSilentSnapshots"`
	SilentSnapshots        []*ManifestWithError  `json:"silentSnapshots,omitempty"`
	MissingSources         []MissingSourceStatus `json:"missingSources,omitempty"`
}

// EventArgsType returns the type of event arguments for DigestStatus.
func (d DigestStatus) EventArgsType() grpcapi.NotificationEventArgType {
	return grpcapi.NotificationEventArgType_ARG_TYPE_EMPTY
}

// WindowStartTimestamp returns the start time of the digest window.
func (d DigestStatus) WindowStartTimestamp() time.Time {
	return d.WindowStart.UTC().Truncate(time.Second)
}

// WindowEndTimestamp returns the end time of the digest window.
func (d DigestStatus) WindowEndTimestamp() time.Time {
	return d.WindowEnd.UTC().Truncate(time.Second)
}

// WindowDuration returns the duration of the digest window.
func (d DigestStatus) WindowDuration() time.Duration {
	return d.WindowEndTimestamp().Sub(d.WindowStartTimestamp()).Round(durationPrecision)
}

// HasContent returns true if there is any notification or snapshot activity to report.
func (d DigestStatus) HasContent() bool {
	if len(d.NotifiedSnapshots) > 0 || len(d.Errors) > 0 {
		return true
	}

	if d.IncludeSilentSnapshots && (len(d.SilentSnapshots) > 0 || len(d.MissingSources) > 0) {
		return true
	}

	return false
}

// Counts returns counts of errors, warnings, successful snapshots, and missing sources.
func (d DigestStatus) Counts() (numErrors, numWarnings, numSuccess, numMissing int) {
	numErrors = len(d.Errors)
	numMissing = len(d.MissingSources)

	allSnaps := make([]*ManifestWithError, 0, len(d.NotifiedSnapshots)+len(d.SilentSnapshots))
	allSnaps = append(allSnaps, d.NotifiedSnapshots...)
	allSnaps = append(allSnaps, d.SilentSnapshots...)

	for _, s := range allSnaps {
		switch s.StatusCode() {
		case StatusCodeFatal:
			numErrors++
		case StatusCodeWarnings, StatusCodeIncomplete:
			numWarnings++
		case StatusCodeSuccess:
			numSuccess++
		}
	}

	return numErrors, numWarnings, numSuccess, numMissing
}

// OverallStatusCode returns StatusCodeFatal, StatusCodeWarnings, or StatusCodeSuccess.
func (d DigestStatus) OverallStatusCode() string {
	numErrors, numWarnings, _, numMissing := d.Counts()
	if numErrors > 0 {
		return StatusCodeFatal
	}

	if numWarnings > 0 || numMissing > 0 {
		return StatusCodeWarnings
	}

	return StatusCodeSuccess
}

// OverallStatus returns a human-readable summary string suitable for notification subjects.
func (d DigestStatus) OverallStatus() string {
	numErrors, numWarnings, numSuccess, numMissing := d.Counts()

	var parts []string

	if numErrors > 0 {
		if numErrors == 1 {
			parts = append(parts, "1 error")
		} else {
			parts = append(parts, fmt.Sprintf("%d errors", numErrors))
		}
	}

	if numWarnings > 0 {
		if numWarnings == 1 {
			parts = append(parts, "1 warning")
		} else {
			parts = append(parts, fmt.Sprintf("%d warnings", numWarnings))
		}
	}

	if numSuccess > 0 {
		if numSuccess == 1 {
			parts = append(parts, "1 snapshot succeeded")
		} else {
			parts = append(parts, fmt.Sprintf("%d snapshots succeeded", numSuccess))
		}
	}

	if numMissing > 0 {
		if numMissing == 1 {
			parts = append(parts, "1 source without snapshot")
		} else {
			parts = append(parts, fmt.Sprintf("%d sources without snapshot", numMissing))
		}
	}

	if len(parts) == 0 {
		return "Kopia Digest: no activity"
	}

	return "Kopia Digest: " + strings.Join(parts, ", ")
}
