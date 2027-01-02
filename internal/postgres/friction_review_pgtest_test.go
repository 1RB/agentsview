//go:build pgtest

package postgres

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/db/frictiondb"
	"go.kenn.io/agentsview/internal/friction"
	"go.kenn.io/agentsview/internal/friction/filing"
	"go.kenn.io/agentsview/internal/friction/review"
	"go.kenn.io/agentsview/internal/kata"
	"go.kenn.io/agentsview/internal/kata/katatest"
)

type pausedFrictionSelection struct {
	review.Store
	selected, resume chan struct{}
	once             sync.Once
}

func (s *pausedFrictionSelection) FrictionSubjectsForDate(ctx context.Context, date string, loc *time.Location, includeDigested bool) ([]frictiondb.FrictionSubject, error) {
	subjects, err := s.Store.FrictionSubjectsForDate(ctx, date, loc, includeDigested)
	if err != nil {
		return nil, err
	}
	s.once.Do(func() {
		close(s.selected)
		select {
		case <-s.resume:
		case <-ctx.Done():
		}
	})
	return subjects, ctx.Err()
}

func TestFrictionConcurrentBuildsAfterActivityMoves(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		competingBuild bool
	}{
		{"postgres builders", true},
		{"postgres push without another builder", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, hub := openFrictionParityStores(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			other, err := NewStore(t.Context(), testPGURL(t), "agentsview_friction_digest_test", true)
			require.NoError(t, err)
			t.Cleanup(func() { _ = other.Close() })
			paused := &pausedFrictionSelection{Store: hub, selected: make(chan struct{}), resume: make(chan struct{})}
			var resumeOnce sync.Once
			resume := func() { resumeOnce.Do(func() { close(paused.resume) }) }
			defer resume()
			now := func() time.Time { return time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC) }
			first := &review.Runner{Store: paused, Now: now}
			second := &review.Runner{Store: other, Now: now}
			done := make(chan struct{})
			var firstReport review.Report
			var buildErr error
			go func() {
				defer close(done)
				firstReport, buildErr = first.BuildDate(ctx, "2026-09-15", review.BuildOptions{})
			}()
			defer func() {
				cancel()
				resume()
				<-done
			}()
			select {
			case <-paused.selected:
			case <-ctx.Done():
				require.NoError(t, ctx.Err())
			}

			// The first builder has selected a and b. A sync moves a to the
			// next day and replaces its findings before the build reads them.
			session, err := local.GetSession(ctx, "a")
			require.NoError(t, err)
			require.NotNil(t, session)
			session.EndedAt = new("2026-09-16T01:00:00Z")
			require.NoError(t, local.UpsertSession(ctx, *session))
			require.NoError(t, local.UpdateSessionSignals(ctx, "a", db.SessionSignalUpdate{
				Friction: &db.SessionFrictionUpdate{
					RulesVersion: friction.RulesVersion, Hash: "resumed",
					Findings: []db.FrictionFinding{{
						SessionID: "a", Kind: "correction", Detector: "correction.coding",
						Text: "changed after selection", Title: "updated", Fingerprint: "updated", RulesVersion: friction.RulesVersion,
					}},
				},
			}))
			syncer := &Sync{pg: hub.DB(), local: local, machine: "machine", schema: "agentsview_friction_digest_test", schemaDone: true}
			_, err = syncer.Push(ctx, true, nil)
			require.NoError(t, err)
			buildSecond := func() {
				secondReport, err := second.BuildDate(ctx, "2026-09-16", review.BuildOptions{})
				require.NoError(t, err)
				require.True(t, secondReport.Written)
			}
			if tc.competingBuild {
				buildSecond()
			}
			resume()
			select {
			case <-done:
				require.NoError(t, buildErr)
			case <-ctx.Done():
				require.NoError(t, ctx.Err())
			}
			require.True(t, firstReport.Written)
			storedFirst, err := hub.GetFrictionDigest(ctx, "2026-09-15")
			require.NoError(t, err)
			require.NotNil(t, storedFirst)
			assert.Equal(t, 1, storedFirst.SessionsScanned)
			snapshot, err := review.DecodeSnapshot(storedFirst.SnapshotJSON)
			require.NoError(t, err)
			require.Len(t, snapshot.Signals, 1)
			assert.Equal(t, "b", snapshot.Signals[0].SubjectID)
			if !tc.competingBuild {
				buildSecond()
			}
			storedSecond, err := other.GetFrictionDigest(ctx, "2026-09-16")
			require.NoError(t, err)
			require.NotNil(t, storedSecond)
			assert.Equal(t, 2, storedSecond.SessionsScanned)
			assert.Contains(t, string(storedSecond.Markdown), "changed after selection")
			var sessions, occurrences int
			require.NoError(t, hub.DB().QueryRowContext(ctx, `SELECT SUM(session_count), SUM(occurrence_count) FROM friction_patterns`).Scan(&sessions, &occurrences))
			assert.Equal(t, 3, sessions, "each of the three reviewed sessions contributes once")
			assert.Equal(t, 3, occurrences)
		})
	}
}

// The same archive digested on SQLite and on its PostgreSQL hub produces
// identical Markdown and summary JSON.
func TestFrictionRunnerParitySQLiteAndPG(t *testing.T) {
	t.Parallel()
	local, pgStore := openFrictionParityStores(t)
	now := func() time.Time { return time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC) }
	build := func(s review.Store) ([]byte, []byte) {
		r := &review.Runner{Store: s, Loc: time.UTC, Now: now, BackfillDays: 7}
		reps, err := r.CatchUp(t.Context())
		require.NoError(t, err)
		require.Equal(t, []string{"2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18", "2026-09-19", "2026-09-20", "2026-09-21"},
			func() []string {
				out := []string{}
				for _, rep := range reps {
					out = append(out, rep.Date)
				}
				return out
			}())
		d, err := s.GetFrictionDigest(t.Context(), "2026-09-15")
		require.NoError(t, err)
		require.NotNil(t, d)
		return d.Markdown, d.SummaryJSON
	}
	sqliteMD, sqliteSummary := build(local)
	pgMD, pgSummary := build(pgStore)
	assert.Equal(t, string(sqliteMD), string(pgMD))
	assert.Equal(t, string(sqliteSummary), string(pgSummary))
	assert.Contains(t, string(pgMD), "`agent:claude`")
}

func TestFrictionHubCatchesUpAfterLatePush(t *testing.T) {
	t.Parallel()
	local, hub := openFrictionParityStores(t)
	r := &review.Runner{Store: hub, Loc: time.UTC, Now: func() time.Time {
		return time.Date(2026, 9, 17, 10, 0, 0, 0, time.UTC)
	}, BackfillDays: 7}
	_, err := r.CatchUp(t.Context())
	require.NoError(t, err)
	for _, s := range []struct{ id, version string }{
		{"late-old", "friction-v0"},
		{"late-new", "friction-v3"},
		{"disabled", ""},
		{"skipped-old", "friction-v0:skipped"},
		{"skipped-new", "friction-v3:skipped"},
	} {
		ended := "2026-09-15T12:00:00Z"
		require.NoError(t, local.UpsertSession(t.Context(), db.Session{
			ID: s.id, Project: "p", Machine: "machine", Agent: "claude", EndedAt: &ended,
		}))
		var findings []db.FrictionFinding
		if !strings.HasSuffix(s.version, ":skipped") {
			findings = []db.FrictionFinding{{
				SessionID: s.id, Kind: "correction", Detector: "correction.coding",
				Text: s.id, Title: s.id, Fingerprint: s.id, RulesVersion: s.version,
			}}
		}
		require.NoError(t, local.UpdateSessionSignals(t.Context(), s.id, db.SessionSignalUpdate{
			Friction: &db.SessionFrictionUpdate{
				RulesVersion: s.version, Hash: s.id,
				Findings: findings,
			},
		}))
	}
	syncer := &Sync{pg: hub.DB(), local: local, machine: "machine", schema: "agentsview_friction_digest_test", schemaDone: true}
	_, err = syncer.Push(t.Context(), true, nil)
	require.NoError(t, err)
	reps, err := r.CatchUp(t.Context())
	require.NoError(t, err)
	require.Len(t, reps, 1)
	assert.Equal(t, "2026-09-15", reps[0].Date)
	got, err := hub.GetFrictionDigest(t.Context(), "2026-09-15")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 4, got.SessionsScanned)
	assert.Equal(t, []string{"excluded", "skipped-new", "skipped-old"}, reps[0].Snapshot.SessionsSkipped)
	assert.Contains(t, string(got.Markdown), "late-old")
	assert.Contains(t, string(got.Markdown), "late-new")
	assert.NotContains(t, string(got.Markdown), "disabled")
	var count int
	require.NoError(t, hub.pg.QueryRowContext(t.Context(), `SELECT session_count FROM friction_patterns WHERE last_subject_id = 'a'`).Scan(&count))
	assert.Equal(t, 1, count, "rebuilding a date must not recount previous members")
	again, err := r.CatchUp(t.Context())
	require.NoError(t, err)
	assert.Empty(t, again)
}

func TestFrictionMidnightDSTParity(t *testing.T) {
	t.Parallel()
	local, hub := openFrictionParityStores(t)
	loc, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	for _, s := range []struct{ id, ended string }{
		{"before", "2026-09-06T03:59:59Z"},
		{"first", "2026-09-06T04:00:00Z"},
		{"late", "2026-09-07T02:59:59Z"},
		{"after", "2026-09-07T03:00:00Z"},
	} {
		require.NoError(t, local.UpsertSession(t.Context(), db.Session{
			ID: s.id, Project: "p", Machine: "machine", Agent: "claude", EndedAt: &s.ended,
		}))
		require.NoError(t, local.UpdateSessionSignals(t.Context(), s.id, db.SessionSignalUpdate{
			Friction: &db.SessionFrictionUpdate{RulesVersion: friction.RulesVersion, Hash: s.id},
		}))
	}
	syncer := &Sync{pg: hub.DB(), local: local, machine: "machine", schema: "agentsview_friction_digest_test", schemaDone: true}
	_, err = syncer.Push(t.Context(), true, nil)
	require.NoError(t, err)
	for name, store := range map[string]review.Store{"sqlite": local, "postgres": hub} {
		t.Run(name, func(t *testing.T) {
			subjects, err := store.FrictionSubjectsForDate(t.Context(), "2026-09-06", loc, false)
			require.NoError(t, err)
			ids := []string{}
			for _, s := range subjects {
				ids = append(ids, s.SubjectID)
			}
			assert.ElementsMatch(t, []string{"first", "late"}, ids)
			dates, err := store.FrictionPendingDates(t.Context(), "2026-09-06", "2026-09-06", loc)
			require.NoError(t, err)
			assert.Equal(t, []string{"2026-09-06"}, dates)
		})
	}
}

func TestPGFrictionCatchUpRefreshesUpgradedPreV13DigestForRetryAndReopen(t *testing.T) {
	t.Parallel()
	local, hub := openFrictionParityStores(t)
	ctx := t.Context()
	now := time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC)
	occurred := time.Date(2026, 9, 20, 12, 0, 0, 0, time.UTC)
	closedAt := time.Date(2026, 9, 19, 12, 0, 0, 0, time.UTC)
	ended := "2026-09-20T12:00:00Z"
	retryText := "pg build failed after v12 upgrade"
	reopenText := "pg reopen error after v12 upgrade"
	makeFinding := func(sid, text, rv string, seq int) db.FrictionFinding {
		ord, callIdx := seq+1, 0
		sig := friction.Signal{
			Kind: friction.KindError, SubjectID: sid, SubjectKind: friction.SubjectSession,
			Detector: friction.DetectorError, ToolName: "Bash",
			Ordinal: &ord, CallIndex: &callIdx, Text: text, Seq: seq,
		}
		return db.FrictionFinding{
			SessionID: sid, Kind: string(friction.KindError), Detector: friction.DetectorError,
			MessageOrdinal: &ord, CallIndex: &callIdx, ToolName: "Bash", Text: text,
			Title: sig.Title(), Fingerprint: sig.Fingerprint(), OccurredAt: &occurred, Seq: seq,
			RulesVersion: rv,
		}
	}
	seedLocal := func(sid, rv string, findings []db.FrictionFinding) {
		require.NoError(t, local.UpsertSession(ctx, db.Session{
			ID: sid, Project: "p", Machine: "machine", Agent: "claude", EndedAt: &ended,
		}))
		require.NoError(t, local.UpdateSessionSignals(ctx, sid, db.SessionSignalUpdate{
			Friction: &db.SessionFrictionUpdate{RulesVersion: rv, Hash: sid + "-" + rv, Findings: findings},
		}))
	}
	pushLocal := func() {
		syncer := &Sync{pg: hub.DB(), local: local, machine: "machine", schema: "agentsview_friction_digest_test", schemaDone: true}
		_, err := syncer.Push(ctx, true, nil)
		require.NoError(t, err)
	}

	// Start with two sessions with errors plus one silent v12 session (0 findings)
	// on 2026-09-20, plus an older v12 error on 2026-09-10 (outside BackfillDays=7)
	// that recurs on 2026-09-20 with no pending retry.
	recurText := "pg cross-window recurring failure"
	oldEnded := "2026-09-10T12:00:00Z"
	oldOccurred := time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC)
	makeOldFinding := func(sid, rv string) db.FrictionFinding {
		f := makeFinding(sid, recurText, rv, 0)
		f.OccurredAt = &oldOccurred
		return f
	}
	require.NoError(t, local.UpsertSession(ctx, db.Session{
		ID: "upg-old", Project: "p", Machine: "machine", Agent: "claude", EndedAt: &oldEnded,
	}))
	require.NoError(t, local.UpdateSessionSignals(ctx, "upg-old", db.SessionSignalUpdate{
		Friction: &db.SessionFrictionUpdate{RulesVersion: "friction-v12", Hash: "upg-old-v12", Findings: []db.FrictionFinding{makeOldFinding("upg-old", "friction-v12")}},
	}))
	seedLocal("upg-s1", "friction-v12", []db.FrictionFinding{
		makeFinding("upg-s1", retryText, "friction-v12", 0),
		makeFinding("upg-s1", reopenText, "friction-v12", 1),
		makeFinding("upg-s1", recurText, "friction-v12", 2),
	})
	seedLocal("upg-s2", "friction-v12", []db.FrictionFinding{
		makeFinding("upg-s2", retryText, "friction-v12", 0),
	})
	seedLocal("upg-silent", "friction-v12", nil)
	pushLocal()

	r := &review.Runner{Store: hub, Loc: time.UTC, Now: func() time.Time { return now }, BackfillDays: 7}
	_, err := r.BuildDate(ctx, "2026-09-10", review.BuildOptions{})
	require.NoError(t, err)
	_, err = r.CatchUp(ctx)
	require.NoError(t, err)
	_, err = hub.pg.ExecContext(ctx, `UPDATE friction_digests SET rules_version = 'friction-v12' WHERE date IN ('2026-09-10', '2026-09-20')`)
	require.NoError(t, err)

	retryFP := makeFinding("upg-s1", retryText, friction.RulesVersion, 0).Fingerprint
	reopenFP := makeFinding("upg-s1", reopenText, friction.RulesVersion, 1).Fingerprint
	pastDue := now.Add(-time.Hour)
	require.NoError(t, hub.SaveFrictionFilingState(ctx, frictiondb.FrictionFilingState{
		Fingerprint:   retryFP,
		State:         frictiondb.FrictionFilingRetry,
		Attempts:      1,
		FirstFailedAt: &pastDue,
		NextAttemptAt: &pastDue,
		LastError:     "temporary error",
		UpdatedAt:     pastDue,
	}))

	ks := katatest.New(t)
	conn := kata.NewConn(kata.Config{Enabled: true, Hub: true, Endpoint: ks.Endpoint(), Project: katatest.DefaultProjectName})
	projUID, err := conn.ProjectUID(ctx)
	require.NoError(t, err)
	closedIssue := ks.AddIssue(katatest.Issue{
		Title:        "pg closed issue",
		Status:       "closed",
		ClosedReason: "done",
		ClosedAt:     &closedAt,
	})
	require.NoError(t, hub.SaveFrictionIssueLink(ctx, frictiondb.FrictionIssueLink{
		Fingerprint:     reopenFP,
		KataInstanceUID: conn.InstanceUID(),
		KataProjectUID:  projUID,
		IssueUID:        closedIssue.UID,
		QualifiedID:     "test#pg1",
		WebURL:          "https://kata.example.test/issues/pg1",
		Source:          frictiondb.FrictionIssueSourceCreated,
		LinkedAt:        closedAt,
	}))

	// Staggered upgrade: upgrade upg-s1 and upg-old to friction-v13 and push,
	// leaving upg-s2 and the previously silent upg-silent at friction-v12.
	require.NoError(t, local.UpdateSessionSignals(ctx, "upg-old", db.SessionSignalUpdate{
		Friction: &db.SessionFrictionUpdate{RulesVersion: friction.RulesVersion, Hash: "upg-old-v13", Findings: []db.FrictionFinding{makeOldFinding("upg-old", friction.RulesVersion)}},
	}))
	seedLocal("upg-s1", friction.RulesVersion, []db.FrictionFinding{
		makeFinding("upg-s1", retryText, friction.RulesVersion, 0),
		makeFinding("upg-s1", reopenText, friction.RulesVersion, 1),
		makeFinding("upg-s1", recurText, friction.RulesVersion, 2),
	})
	pushLocal()

	reps, err := r.CatchUp(ctx)
	require.NoError(t, err)
	gotDates := make([]string, 0, len(reps))
	for _, rep := range reps {
		gotDates = append(gotDates, rep.Date)
	}
	assert.Equal(t, []string{"2026-09-10", "2026-09-20"}, gotDates)
	again, err := r.CatchUp(ctx)
	require.NoError(t, err)
	assert.Empty(t, again, "mixed-version digest must not rebuild repeatedly while upg-s2/upg-silent are still v12")

	// Upgrade upg-s2 to friction-v13 and push; upg-silent is still v12.
	seedLocal("upg-s2", friction.RulesVersion, []db.FrictionFinding{
		makeFinding("upg-s2", retryText, friction.RulesVersion, 0),
	})
	pushLocal()

	reps, err = r.CatchUp(ctx)
	require.NoError(t, err)
	require.Len(t, reps, 1)
	assert.Equal(t, "2026-09-20", reps[0].Date)
	again, err = r.CatchUp(ctx)
	require.NoError(t, err)
	assert.Empty(t, again, "must stay quiet while previously silent session is still v12")

	// Upgrade the previously silent session to friction-v13 with a new v13
	// interruption finding and push; CatchUp must refresh the digest and include it.
	ord1 := 1
	interruptionSig := friction.Signal{
		Kind: friction.KindInterruption, SubjectID: "upg-silent", SubjectKind: friction.SubjectSession,
		Detector: friction.DetectorInterruption, ToolName: "Bash", Ordinal: &ord1,
	}
	seedLocal("upg-silent", friction.RulesVersion, []db.FrictionFinding{{
		SessionID: "upg-silent", Kind: string(friction.KindInterruption), Detector: friction.DetectorInterruption,
		MessageOrdinal: &ord1, ToolName: "Bash", Title: interruptionSig.Title(),
		Fingerprint: interruptionSig.Fingerprint(), OccurredAt: &occurred, Seq: 0, RulesVersion: friction.RulesVersion,
	}})
	pushLocal()

	reps, err = r.CatchUp(ctx)
	require.NoError(t, err)
	require.Len(t, reps, 1)
	assert.Equal(t, "2026-09-20", reps[0].Date)
	foundSilent := false
	for _, sig := range reps[0].Snapshot.Signals {
		if sig.SubjectID == "upg-silent" && sig.Kind == friction.KindInterruption {
			foundSilent = true
		}
	}
	assert.True(t, foundSilent, "CatchUp must include new v13 interruption from previously silent session")
	again, err = r.CatchUp(ctx)
	require.NoError(t, err)
	assert.Empty(t, again, "fully upgraded digest must not rebuild again")

	f := &filing.Filer{
		Kata:                 conn,
		Store:                hub,
		PublicURL:            "https://av.example.test",
		Now:                  func() time.Time { return now },
		EvaluatedOccurrences: map[string]time.Time{},
	}
	rep, err := f.Reconcile(ctx, filing.Policy{
		Kinds:       []friction.Kind{friction.KindError},
		Since:       "2026-09-15",
		MinSessions: 2,
		MaxNew:      10,
	})
	require.NoError(t, err)
	assert.Equal(t, 2, rep.Created, "both due retry and cross-window recurrence must file on PG after CatchUp")

	reopened, err := f.Reopen(ctx, "2026-09-15", "2026-09-21", time.UTC)
	require.NoError(t, err)
	assert.Equal(t, 1, reopened, "closed linked issue must reopen on PG after CatchUp refreshes upgraded digest")
}

func TestPGFrictionCatchUpWithoutFilingStateTable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, hub := openFrictionParityStores(t)
	_, err := hub.pg.ExecContext(ctx, `DROP TABLE IF EXISTS friction_filing_state`)
	require.NoError(t, err)

	r := &review.Runner{
		Store: hub, Loc: time.UTC,
		Now:          func() time.Time { return time.Date(2026, 9, 22, 10, 0, 0, 0, time.UTC) },
		BackfillDays: 7,
	}
	reps, err := r.CatchUp(ctx)
	require.NoError(t, err)
	assert.NotEmpty(t, reps)
	again, err := r.CatchUp(ctx)
	require.NoError(t, err)
	assert.Empty(t, again)
}

func TestPGFrictionReconcileRetriesAfterMinSessionsRaisedAndVerifiedPriority(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, hub := openFrictionParityStores(t)

	const (
		oldDay    = "2026-09-12"
		digestDay = "2026-09-14"
		retryText = "pg retry error after threshold raise"
		inflated  = "pg inflated error with old denials"
		genuine   = "pg genuine higher verified count"
	)
	now := time.Date(2026, 9, 16, 9, 0, 0, 0, time.UTC)

	saveDigest := func(date string, rev int, sigs ...friction.Signal) {
		snap := review.Snapshot{
			Date: date, Signals: sigs, SessionsScanned: max(1, len(sigs)),
			Timezone: "UTC", RulesVersion: friction.RulesVersion,
		}
		snapJSON, err := review.EncodeSnapshot(snap)
		require.NoError(t, err)
		var patterns []frictiondb.FrictionPatternUpdate
		for _, sig := range sigs {
			patterns = append(patterns, frictiondb.FrictionPatternUpdate{
				Fingerprint: sig.Fingerprint(), Kind: string(sig.Kind), Title: sig.Title(),
				Date: date, SubjectID: sig.SubjectID, Ordinal: sig.Ordinal, Occurrences: 1,
			})
		}
		require.NoError(t, hub.SaveFrictionDigest(ctx, frictiondb.FrictionDigest{
			Date: date, Timezone: "UTC", RulesVersion: friction.RulesVersion,
			BuiltAt: now, Revision: rev, SessionsScanned: max(1, len(sigs)),
			SnapshotJSON: snapJSON, SummaryJSON: friction.RenderSummaryJSON(snap.DigestSnapshot),
			Markdown: friction.RenderMarkdown(snap.DigestSnapshot), MarkdownSHA256: fmt.Sprintf("sha-%s-%d", date, rev),
			RunID: fmt.Sprintf("%s-%d", date, rev),
		}, nil, patterns))
	}

	makeErr := func(text, subject, rv string) friction.Signal {
		ord := 4
		return friction.Signal{
			Kind: friction.KindError, SubjectID: subject, SubjectKind: friction.SubjectSession,
			Detector: "error", ToolName: "Bash", Text: text, Ordinal: &ord, RulesVersion: rv,
		}
	}

	var oldDenials []friction.Signal
	for i := range 3 {
		oldDenials = append(oldDenials, makeErr(inflated, fmt.Sprintf("pg-denial-%d", i), "friction-v12"))
	}
	saveDigest(oldDay, 1, oldDenials...)
	saveDigest(oldDay, 2) // v13 digest without the reclassified denials

	retryErr := makeErr(retryText, "pg-retry-1", friction.RulesVersion)
	ordChurn := 6
	retryChurn := friction.Signal{
		Kind: friction.KindPattern, SubjectID: "pg-retry-1", SubjectKind: friction.SubjectSession,
		Detector: "pattern.edit_churn", Label: "edit_churn", Text: "repeated edits to pg.go",
		Ordinal: &ordChurn, RulesVersion: friction.RulesVersion,
	}
	todaySigs := []friction.Signal{
		retryErr, retryChurn,
		makeErr(inflated, "pg-real-a-0", friction.RulesVersion),
		makeErr(inflated, "pg-real-a-1", friction.RulesVersion),
		makeErr(genuine, "pg-real-b-0", friction.RulesVersion),
		makeErr(genuine, "pg-real-b-1", friction.RulesVersion),
		makeErr(genuine, "pg-real-b-2", friction.RulesVersion),
	}
	saveDigest(digestDay, 1, todaySigs...)

	ks := katatest.New(t)
	conn := kata.NewConn(kata.Config{
		Enabled: true, Hub: true, Endpoint: ks.Endpoint(), Project: katatest.DefaultProjectName,
	})
	cur := now
	f := &filing.Filer{
		Kata: conn, Store: hub, PublicURL: "https://av.example.test",
		Now: func() time.Time { return cur },
	}

	// Put the 1-session error and edit_churn into retry under MinSessions=1.
	first := cur.Add(-time.Hour)
	next := cur.Add(-time.Minute)
	for _, fp := range []string{retryErr.Fingerprint(), retryChurn.Fingerprint()} {
		require.NoError(t, hub.SaveFrictionFilingState(ctx, frictiondb.FrictionFilingState{
			Fingerprint: fp, State: frictiondb.FrictionFilingRetry, Attempts: 1,
			FirstFailedAt: &first, NextAttemptAt: &next, UpdatedAt: next,
		}))
	}

	// Under MinSessions=2 and MaxNew=1, both retries must still proceed AND
	// the single fresh slot must go to the pattern with 3 verified errors over
	// the pattern with 5 stored / 2 verified errors.
	rep, err := f.Reconcile(ctx, filing.Policy{
		Kinds: friction.FileableKinds, Since: digestDay, MinSessions: 2, MaxNew: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, filing.ReconcileReport{Created: 3}, rep)

	inflatedFP := makeErr(inflated, "x", friction.RulesVersion).Fingerprint()
	genuineFP := makeErr(genuine, "x", friction.RulesVersion).Fingerprint()
	rows, _, err := hub.ListFrictionPatterns(ctx, frictiondb.FrictionPatternFilter{
		Fingerprints: []string{retryErr.Fingerprint(), retryChurn.Fingerprint(), genuineFP, inflatedFP},
		Limit:        10,
	})
	require.NoError(t, err)
	byFP := make(map[string]frictiondb.FrictionPattern, len(rows))
	for _, row := range rows {
		byFP[row.Fingerprint] = row
	}
	assert.NotNil(t, byFP[retryErr.Fingerprint()].Issue)
	assert.NotNil(t, byFP[retryChurn.Fingerprint()].Issue)
	assert.NotNil(t, byFP[genuineFP].Issue)
	assert.Nil(t, byFP[inflatedFP].Issue)
}
