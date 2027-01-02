package filing

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"go.kenn.io/agentsview/internal/db/frictiondb"
	"go.kenn.io/agentsview/internal/friction"
	"go.kenn.io/agentsview/internal/kata"
	"go.kenn.io/kit/textcut"
)

const (
	retryFirst     = time.Hour
	retryMax       = 24 * time.Hour
	giveUpAfter    = 14 * 24 * time.Hour
	maxStoredError = 500
)

// Policy is what automatic filing considers: patterns of these kinds last
// seen on or after Since in at least MinSessions sessions. MaxNew, when
// positive, caps how many such patterns one pass tries, so turning
// automatic filing on spreads a backlog over several passes. Patterns
// already waiting to retry are always tried and do not count.
type Policy struct {
	Kinds       []friction.Kind
	Since       string
	MinSessions int
	MaxNew      int
}

// ReconcileReport counts one automatic filing pass.
type ReconcileReport struct {
	Created, Linked, Retry, NeedsPerson int
}

// Reconcile retries patterns waiting to retry, whatever their age, so a
// retry ends in a link or in needs_person, then files recent unlinked
// patterns the policy covers, most frequent first. It skips patterns a
// person paused or must settle and those not yet due, and records why a
// pattern stays unlinked. While Kata is not ready it does nothing, so an
// outage costs no attempts. Because each pass looks at the stored patterns
// afresh, a restart, an outage, or turning automatic filing on later needs
// no catch-up of its own.
func (f *Filer) Reconcile(ctx context.Context, p Policy) (ReconcileReport, error) {
	var rep ReconcileReport
	if f.Kata.Status(ctx, false).State != kata.StateReady {
		return rep, nil
	}
	// Read every candidate before filing any: filing takes a pattern out of
	// the retry state, which would shift the offset-based pages.
	seen := map[string]bool{}
	retries, err := f.candidates(ctx, p.Kinds, frictiondb.FrictionPatternFilter{FilingState: frictiondb.FrictionFilingRetry}, seen)
	if err != nil {
		return rep, err
	}
	fresh, err := f.candidates(ctx, p.Kinds, frictiondb.FrictionPatternFilter{Since: p.Since, MinSessions: p.MinSessions}, seen)
	if err != nil {
		return rep, err
	}
	days := make(dailySignals)
	fileOne := func(pat frictiondb.FrictionPattern, minSessions int, since string) (attempted bool, stop bool, err error) {
		res, err := f.file(ctx, pat.Fingerprint, true, minSessions, since, days)
		switch {
		case errors.Is(err, errStaleRefusalRules):
			// Digest/findings await reclassification under friction-v13; leave
			// filing state alone and do not consume the MaxNew budget.
			return false, false, nil
		case errors.Is(err, errPaused):
			// A person unlinked it meanwhile; leave it paused.
		case err == nil && res.Created:
			rep.Created++
		case err == nil:
			rep.Linked++
		case errors.Is(err, ErrKataNotReady):
			// Kata went away mid-pass; the next pass starts over.
			return false, true, nil
		default:
			state, rerr := f.recordFailure(ctx, pat, err)
			if rerr != nil {
				return false, false, rerr
			}
			if state == frictiondb.FrictionFilingRetry {
				rep.Retry++
			} else {
				rep.NeedsPerson++
			}
		}
		return true, false, nil
	}
	for _, pat := range retries {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		_, stop, err := fileOne(pat, 0, "")
		if err != nil {
			return rep, err
		}
		if stop {
			return rep, nil
		}
	}
	if len(fresh) > 1 {
		if err := f.rankFresh(ctx, fresh, p.MinSessions, p.Since, days); err != nil {
			return rep, err
		}
	}
	newAttempted := 0
	for _, pat := range fresh {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		if p.MaxNew > 0 && newAttempted >= p.MaxNew {
			break
		}
		attempted, stop, err := fileOne(pat, p.MinSessions, p.Since)
		if err != nil {
			return rep, err
		}
		if stop {
			return rep, nil
		}
		if attempted {
			newAttempted++
		}
	}
	return rep, nil
}

// rankFresh orders fresh candidates most frequent first using verified
// friction-v13 counts so reclassified or stale tool refusals cannot inflate a
// pattern's filing priority over genuinely recurring patterns.
func (f *Filer) rankFresh(
	ctx context.Context, fresh []frictiondb.FrictionPattern, minSessions int, since string, days dailySignals,
) error {
	type ranked struct {
		pat         frictiondb.FrictionPattern
		occurrences int
		sessions    int
	}
	items := make([]ranked, len(fresh))
	for i, pat := range fresh {
		if err := ctx.Err(); err != nil {
			return err
		}
		occ, sess := pat.OccurrenceCount, pat.SessionCount
		_, _, display, err := f.resolveSignal(ctx, pat, true, minSessions, since, days)
		switch {
		case err == nil:
			occ, sess = display.OccurrenceCount, display.SessionCount
		case errors.Is(err, errStaleRefusalRules):
			occ, sess = -1, -1
		}
		items[i] = ranked{pat: pat, occurrences: occ, sessions: sess}
	}
	slices.SortStableFunc(items, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(b.occurrences, a.occurrences), cmp.Compare(b.sessions, a.sessions))
	})
	for i, item := range items {
		fresh[i] = item.pat
	}
	return nil
}

// candidates returns the due patterns of each kind that filter selects,
// skipping and then recording those in seen.
func (f *Filer) candidates(
	ctx context.Context, kinds []friction.Kind, filter frictiondb.FrictionPatternFilter, seen map[string]bool,
) ([]frictiondb.FrictionPattern, error) {
	var due []frictiondb.FrictionPattern
	filter.Limit = frictiondb.MaxFrictionListLimit
	for _, kind := range kinds {
		filter.Kind, filter.Cursor = string(kind), ""
		for {
			rows, next, err := f.Store.ListFrictionPatterns(ctx, filter)
			if err != nil {
				return nil, err
			}
			for _, pat := range rows {
				if !seen[pat.Fingerprint] && isDue(pat, f.now()) {
					seen[pat.Fingerprint] = true
					due = append(due, pat)
				}
			}
			if next == "" {
				break
			}
			filter.Cursor = next
		}
	}
	return due, nil
}

func isDue(p frictiondb.FrictionPattern, now time.Time) bool {
	if p.Issue != nil {
		return false
	}
	st := p.Filing
	if st == nil {
		return true
	}
	return st.State == frictiondb.FrictionFilingRetry && (st.NextAttemptAt == nil || !now.Before(*st.NextAttemptAt))
}

// recordFailure stores why the pattern stays unlinked and returns the state.
// Failures a retry cannot fix wait for a person; others retry with growing
// delays until they have failed for giveUpAfter.
func (f *Filer) recordFailure(ctx context.Context, p frictiondb.FrictionPattern, cause error) (string, error) {
	now := f.now().UTC()
	st := frictiondb.FrictionFilingState{
		Fingerprint: p.Fingerprint, State: frictiondb.FrictionFilingRetry,
		Attempts: 1, LastError: textcut.PrefixBytes(cause.Error(), maxStoredError),
		UpdatedAt: now,
	}
	first := now
	if prev := p.Filing; prev != nil && prev.State == frictiondb.FrictionFilingRetry {
		st.Attempts = prev.Attempts + 1
		if prev.FirstFailedAt != nil {
			first = *prev.FirstFailedAt
		}
	}
	st.FirstFailedAt = &first
	switch {
	case needsPerson(cause):
		st.State = frictiondb.FrictionFilingNeedsPerson
	case now.Sub(first) >= giveUpAfter:
		st.State = frictiondb.FrictionFilingNeedsPerson
		st.LastError = textcut.PrefixBytes(
			fmt.Sprintf("stopped retrying after %d days: %s", int(giveUpAfter.Hours()/24), cause), maxStoredError)
	default:
		next := now.Add(retryDelay(st.Attempts))
		st.NextAttemptAt = &next
	}
	return st.State, f.write(func() error { return f.Store.SaveFrictionFilingState(ctx, st) })
}

// retryDelay doubles from retryFirst up to retryMax.
func retryDelay(attempts int) time.Duration {
	d := retryFirst
	for i := 1; i < attempts && d < retryMax; i++ {
		d *= 2
	}
	return min(d, retryMax)
}

// needsPerson reports failures that retrying cannot fix: several candidate
// issues, a missing digest, or a request Kata rejects for its content.
func needsPerson(err error) bool {
	if _, ok := errors.AsType[*AmbiguousError](err); ok {
		return true
	}
	if errors.Is(err, ErrPatternNotFound) || errors.Is(err, ErrNotFileable) ||
		errors.Is(err, kata.ErrIssueInOtherProject) {
		return true
	}
	switch status := kata.StatusOf(err); {
	case status == 0, status == http.StatusUnauthorized, status == http.StatusForbidden,
		status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500:
		return false
	default:
		return status >= 400
	}
}
