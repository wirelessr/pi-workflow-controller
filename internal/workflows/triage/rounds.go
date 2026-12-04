package triage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"pi-workflow-controller/internal/contract"
	"pi-workflow-controller/internal/engine"
	"pi-workflow-controller/internal/runtime"
)

const roundRequirements = `You are the investigator for one round: report it through the round contract and end it at a decision point. Rebuild state from the inputs, not memory. Facts, time anchors and identity decisions you declare are judged by an independent check before later rounds may rely on them; the inputs hold each earlier check and the items recorded absent.`

const identityOnlyRequirements = `Runtime access this round: identity-only. The home stack is not confirmed, so the only runtime action allowed is a read-only identity lookup; the identity skill says which stacks to query. Run no other runtime, log or metric query. Code, documents and the ticket may still be read.`

const openRequirements = `Runtime access this round: open, read-only, with home stack %q as confirmed by an earlier round and its check. Do not change anything in any system.`

const budgetRequirements = `Round time budget: %s. End the round before it; work after the deadline is lost.`

// RoundModels binds the investigator and the independent fact check.
type RoundModels struct {
	Investigator, Validator, Steward runtime.ModelSpec
}

// RoundPolicy bounds the rounds; the workflow definition names every value.
type RoundPolicy struct {
	// MaxRounds is Rmax and includes the identity round.
	MaxRounds int
	// MaxRejections is Fmax: an item the check does not accept this many
	// times across rounds is recorded absent with a gap.
	MaxRejections int
	// TimeoutRetries reruns a round or its fact check after a recoverable
	// failure (attempt timeout or failed compaction), in a fresh session from
	// the same committed inputs.
	TimeoutRetries int
	RoundTimeout   time.Duration
	// CheckTimeout bounds each fact check, AuditTimeout each audit.
	CheckTimeout   time.Duration
	AuditTimeout   time.Duration
	StewardTimeout time.Duration
	// MaxChallenges is Cmax, the steward challenges at T1, T2a and T2b of
	// the whole run; T3 redirections and T4 direction checks do not count.
	MaxChallenges int
	// DirectionCheckEvery runs the steward at T4 once this many continue
	// rounds have passed with no steward call; any steward call restarts
	// the count. 0 disables T4.
	DirectionCheckEvery int
	// HandoffPercent is the context usage at which the session is strictly
	// closed and the next round starts fresh.
	HandoffPercent float64
	Vision         VisionPolicy
	Verification   VerificationPolicy
	// Report is kept in reserve by every budget check.
	Report ReportPolicy
}

func (p RoundPolicy) check() error {
	if p.MaxRounds < 1 || p.MaxRejections < 1 || p.MaxChallenges < 1 || p.TimeoutRetries < 0 || p.RoundTimeout <= 0 || p.CheckTimeout <= 0 || p.AuditTimeout <= 0 || p.StewardTimeout <= 0 {
		return fmt.Errorf("round policy needs MaxRounds, MaxRejections and MaxChallenges of at least 1, TimeoutRetries of at least 0 and positive RoundTimeout, CheckTimeout, AuditTimeout and StewardTimeout")
	}
	if p.DirectionCheckEvery < 0 {
		return fmt.Errorf("round policy DirectionCheckEvery: got %d; want 0 (disabled) or more", p.DirectionCheckEvery)
	}
	if math.IsNaN(p.HandoffPercent) || p.HandoffPercent <= 0 || p.HandoffPercent > 100 {
		return fmt.Errorf("round policy needs a HandoffPercent in (0,100]")
	}
	if err := p.Vision.check(); err != nil {
		return err
	}
	if err := p.Report.check(); err != nil {
		return err
	}
	return p.Verification.check()
}

// checkRun checks the policy against the run's limits before any work.
func (p RoundPolicy) checkRun(run engine.RunPolicy) error {
	if err := p.check(); err != nil {
		return err
	}
	if run.MaxLiveSessions < len(verifierRoles)+1 {
		return fmt.Errorf("verification needs %d live sessions beside the investigator's: the run allows %d", len(verifierRoles), run.MaxLiveSessions)
	}
	if p.Vision.MaxSteps > 0 && p.Vision.Parallel > run.MaxLiveSessions-1 {
		return fmt.Errorf("vision Parallel %d leaves no live session for the investigator: the run allows %d live sessions", p.Vision.Parallel, run.MaxLiveSessions)
	}
	return nil
}

// RoundRecord is one accepted round with its check, fact status, session
// observation and audit; Check and Status are zero when the round declared
// nothing to judge.
type RoundRecord struct {
	Round, Check, Status, Observation, Audit contract.Ref
}

// StewardRecord is one steward verdict.
type StewardRecord struct {
	Trigger string
	Round   int
	Ref     contract.Ref
	Verdict string
}

// ClaimRecord is one verification of a candidate: the claim, the role
// delivery and the steward's T2b verdict on it.
type ClaimRecord struct {
	Round                     int
	Claim, Delivery, T2a, T2b contract.Ref
	Passed                    bool
}

// Rounds is the outcome of the investigation: it ends when the steward
// passes a verified claim at T2b, at a blocked round, or at a limit, which
// Limit names; with LimitRun and no Records, the budget could not cover
// even the first round.
type Rounds struct {
	// Inputs are every committed result of the investigation, labeled,
	// for the report.
	Inputs   []LabeledRef
	Records  []RoundRecord
	Stewards []StewardRecord
	Claims   []ClaimRecord
	// Vision holds the vision batch records, with their gaps.
	Vision     []contract.Ref
	Last       Round
	Limit      string
	HomeStack  string
	Recoveries []RecoveryFailure
}

const (
	LimitRounds        = "rounds"
	LimitRun           = "run budget"
	LimitChallenges    = "steward challenges"
	LimitVerifications = "verifications"
)

// Passed reports whether the investigation ended with a claim the steward
// passed after verification.
func (r Rounds) Passed() bool { return len(r.Claims) > 0 && r.Claims[len(r.Claims)-1].Passed }

// ledger is the state the rounds carry: rejections per item key, items
// recorded absent with their gap, and the confirmed home stack.
type ledger struct {
	rejections map[string]int
	absent     map[string]string
	home       string
}

// runRounds runs investigation rounds from the S0 outputs. A session is
// reused while its context usage stays below the handoff threshold; a
// timed-out round reruns in a fresh session from the same inputs.
func runRounds(ctx context.Context, r *engine.Run, skills Skills, s0 S0, models RoundModels, policy RoundPolicy) (out Rounds, err error) {
	if err := policy.checkRun(r.Snapshot().Policy); err != nil {
		return out, err
	}
	root := r.Root()
	inputs := []LabeledRef{{"caller prompt", s0.Prompt}, {"intake", s0.Intake}, {"facts", s0.Facts}, {"fact check", s0.Check}, {"fact status", s0.Status}}
	// Whoever reports the outcome, failed or not, gets what was committed;
	// session observations go to the report only.
	var reportOnly []LabeledRef
	defer func() { out.Inputs = append(slices.Clone(inputs), reportOnly...) }()
	book := &ledger{rejections: map[string]int{}, absent: map[string]string{}}
	var ts *TaskSession
	var feedback *engine.Feedback
	var last engine.StepResult
	visionUsed, challenges := 0, 0
	// quiet counts the continue rounds since the last steward call in
	// which no steward ran; it triggers T4.
	quiet := 0
	// vision runs one contract's vision requests and makes the results
	// inputs of the next round.
	// With dispatch false, as after the last round, every request gets a
	// gap; requests the budget cannot cover get one too. Only when not even
	// the batch record fits is nothing recorded; the run is then out of
	// attempts and the budget check ends the rounds.
	vision := func(key, label string, owner contract.Ref, requests []VisionRequest, dispatch bool) error {
		snapshot := r.Snapshot()
		if len(requests) == 0 || snapshot.Policy.MaxTotalAttempts-len(snapshot.Attempts) < batchAttach {
			return nil
		}
		allowed := 0
		if dispatch {
			allowed = visionAllowed(snapshot, policy, visionUsed)
		}
		ref, batch, fails, err := runVision(ctx, r, s0.Ticket, policy, key, owner, requests, allowed)
		out.Recoveries = append(out.Recoveries, fails...)
		if err != nil {
			return err
		}
		visionUsed += len(batch.Results)
		out.Vision = append(out.Vision, ref)
		inputs = append(inputs, LabeledRef{"vision status of " + label, ref})
		for _, res := range batch.Results {
			inputs = append(inputs, LabeledRef{fmt.Sprintf("vision %s of %s", res.ID, label), res.Vision})
		}
		return nil
	}
	facts, err := readAccepted[Facts](ctx, r, s0.Facts, FactsSchema)
	if err != nil {
		return out, err
	}
	if err := vision("vision-facts", "facts", s0.Facts, facts.Data.VisionRequests, true); err != nil {
		return out, err
	}
	for n := 1; ; n++ {
		if !roundFits(r.Snapshot(), policy) {
			out.Limit = LimitRun
			break
		}
		names := []string{skills.Entry("investigator"), skills.Entry("core"), skills.Entry("identity")}
		if n == 1 {
			names = []string{skills.Entry("identity"), skills.Entry("core")}
		}
		// The gate this round runs under; its audit judges against it.
		home := book.home
		gate := identityOnlyRequirements
		if home != "" {
			gate = fmt.Sprintf(openRequirements, home)
		}
		t := newTask(r, "investigator", s0.Ticket, names, roundRequirements, gate, fmt.Sprintf(budgetRequirements, policy.RoundTimeout), citationRequirements)
		t.Round, t.Citable = n, slices.Clone(inputs)
		var round Round
		var attempts []observed
		step := TaskStep{Model: models.Investigator, Stage: "investigator", Key: "round", Task: t, Schema: RoundSchema, Inputs: t.inputs(), Recovery: true, Timeout: policy.RoundTimeout,
			Validate: func(ctx context.Context, ref contract.Ref) error {
				var err error
				round, err = checkRound(ctx, r, ref, roundCheck{inputs: t.inputs(), absent: book.absent})
				return err
			},
			Observed: func(id string, o *engine.Observation) { attempts = append(attempts, observed{id, o}) }}
		ref, failures, err := RetryInputs(ctx, r, root, fmt.Sprintf("round-%d", n), "round", policy.TimeoutRetries, func(ctx context.Context, s *engine.Scope, retry *engine.Feedback) (contract.Ref, error) {
			if ts == nil {
				opened, err := OpenTaskSession(ctx, r, step)
				if err != nil {
					return contract.Ref{}, err
				}
				ts = &opened
			}
			if retry != nil {
				retry = &engine.Feedback{Message: fmt.Sprintf(rerunNote, retry.SourceCode) + retry.Message, SourceAttemptID: retry.SourceAttemptID, SourceCode: retry.SourceCode}
			}
			step.Scope, step.Feedback = s, joinFeedback(retry, feedback)
			res, err := ts.Run(ctx, r, step)
			var failure *TaskFailure
			if errors.As(err, &failure) {
				// Recovery closes this session before a retry; any other
				// failure ends the run, whose cleanup closes it.
				ts = nil
				return res.Output, err
			}
			if err == nil && res.Execution.SessionID != ts.Identity.SessionID {
				return res.Output, fmt.Errorf("investigator execution identity mismatch")
			}
			last = res
			return res.Output, err
		}, nil)
		out.Recoveries = append(out.Recoveries, failures...)
		if err != nil {
			return out, err
		}
		record := RoundRecord{Round: ref}
		inputs = append(inputs, LabeledRef{fmt.Sprintf("round %d", n), ref})
		feedback = nil
		var supported map[string]bool
		if len(roundJudged(round)) > 0 {
			var fails []RecoveryFailure
			record.Check, record.Status, supported, feedback, fails, err = judgeRound(ctx, r, skills, s0, models.Validator, policy, n, ref, round, book)
			out.Recoveries = append(out.Recoveries, fails...)
			if err != nil {
				return out, err
			}
			inputs = append(inputs, LabeledRef{fmt.Sprintf("round %d fact check", n), record.Check}, LabeledRef{fmt.Sprintf("round %d fact status", n), record.Status})
		}
		updateHome(book, round, supported)
		var entries map[string]bool
		if record.Observation, entries, err = attachObservations(ctx, r, fmt.Sprintf("round-%d-observation", n), ref, attempts); err != nil {
			return out, err
		}
		reportOnly = append(reportOnly, LabeledRef{fmt.Sprintf("round %d observation", n), record.Observation})
		observation, err := readAccepted[ObservationRecord](ctx, r, record.Observation, ObservationSchema)
		if err != nil {
			return out, err
		}
		var findings Audit
		var fails []RecoveryFailure
		record.Audit, findings, fails, err = runAudit(ctx, r, skills, audit{Model: models.Validator, Ticket: s0.Ticket, Round: n, Ref: ref, Data: round, Observation: record.Observation, Record: observation.Data, Entries: entries, Home: home, Retries: policy.TimeoutRetries, Timeout: policy.AuditTimeout})
		out.Recoveries = append(out.Recoveries, fails...)
		if err != nil {
			return out, err
		}
		inputs = append(inputs, LabeledRef{fmt.Sprintf("round %d audit", n), record.Audit})
		if len(findings.Findings) > 0 {
			feedback = joinFeedback(feedback, &engine.Feedback{Message: fmt.Sprintf("The audit of round %d reported %d findings; read round %d audit.", n, len(findings.Findings), n), Refs: []contract.Ref{record.Audit}})
		}
		out.Records, out.Last, out.HomeStack = append(out.Records, record), round, book.home
		if err := root.Decision(ctx, fmt.Sprintf("round-%d-recorded", n), "Investigation round accepted with status "+round.Status+"; not a verified finding", []contract.Ref{ref}); err != nil {
			return out, err
		}
		// ask runs the steward at a trigger, records it, restarts the quiet
		// round count and adds a challenge to the next round's feedback.
		asked := false
		ask := func(trigger string) (Steward, error) {
			key := fmt.Sprintf("steward-%s-round-%d", strings.ToLower(trigger), n)
			skipped := trigger == "T2b" && out.Limit == LimitChallenges
			sref, v, fails, err := runSteward(ctx, r, skills, steward{Model: models.Steward, Ticket: s0.Ticket, Trigger: trigger, Key: key, Round: n, Citable: slices.Clone(inputs), Unconfirmed: book.home == "", SkippedT2a: skipped, Retries: policy.TimeoutRetries, Timeout: policy.StewardTimeout})
			out.Recoveries = append(out.Recoveries, fails...)
			if err != nil {
				return v, err
			}
			out.Stewards = append(out.Stewards, StewardRecord{Trigger: trigger, Round: n, Ref: sref, Verdict: v.Verdict})
			inputs = append(inputs, LabeledRef{fmt.Sprintf("steward %s after round %d", trigger, n), sref})
			quiet, asked = 0, true
			if v.Verdict == "challenge" {
				if trigger != "T3" && trigger != "T4" {
					challenges++
				}
				feedback = joinFeedback(challengeFeedback(sref, v), feedback)
			}
			return v, nil
		}
		// T1 runs after the identity round unless it ended the
		// investigation; a T1 challenge goes to round 2 before any candidate
		// of round 1 is gated, when there is a round 2.
		t1Challenge := false
		if n == 1 && round.Status != "blocked" {
			v, err := ask("T1")
			if err != nil {
				return out, err
			}
			t1Challenge = v.Verdict == "challenge"
		}
		switch round.Status {
		case "blocked":
		case "continue":
			// The count reads only the round status, never its content. No
			// round would act on a challenge after the last one.
			if !asked {
				quiet++
			}
			if policy.DirectionCheckEvery > 0 && quiet >= policy.DirectionCheckEvery && n < policy.MaxRounds {
				if _, err := ask("T4"); err != nil {
					return out, err
				}
			}
		case "candidate":
			// With no round left the candidate is still gated.
			if t1Challenge && n < policy.MaxRounds {
				break
			}
			// With the challenges spent the steward gate is skipped, but the
			// candidate still gets the independent verification: ending
			// here would report the best answer unverified (user decision,
			// a revision of "any spent budget goes to the report").
			var t2a contract.Ref
			if challenges >= policy.MaxChallenges {
				out.Limit = LimitChallenges
			} else {
				v, err := ask("T2a")
				if err != nil {
					return out, err
				}
				if v.Verdict != "pass" {
					break
				}
				t2a = out.Stewards[len(out.Stewards)-1].Ref
			}
			if len(out.Claims) >= policy.Verification.MaxRuns {
				out.Limit = LimitVerifications
				break
			}
			if !verificationFits(r.Snapshot(), policy) {
				out.Limit = LimitRun
				break
			}
			claim := claimFor(ref, *round.Candidate, t2a)
			claimRef, err := root.Attach(ctx, engine.AttachSpec{Key: fmt.Sprintf("claim-round-%d", n), Output: contract.Spec{SchemaID: ClaimSchema}, Data: claim})
			if err != nil {
				return out, err
			}
			deliveryRef, delivery, fails, err := runVerification(ctx, r, s0.Ticket, policy.Verification, policy.TimeoutRetries, len(out.Claims)+1, claimRef, claim)
			out.Recoveries = append(out.Recoveries, fails...)
			if err != nil {
				// Keep the committed claim for whoever reports the failure.
				out.Claims = append(out.Claims, ClaimRecord{Round: n, Claim: claimRef, T2a: t2a})
				return out, err
			}
			label := fmt.Sprintf("verification %d", len(out.Claims)+1)
			inputs = append(inputs, LabeledRef{label + " claim", claimRef}, LabeledRef{label + " delivery", deliveryRef})
			for _, role := range delivery.Roles {
				if role.Result != nil {
					inputs = append(inputs, LabeledRef{label + " " + role.Role, *role.Result})
				}
			}
			record := ClaimRecord{Round: n, Claim: claimRef, Delivery: deliveryRef, T2a: t2a}
			v, err := ask("T2b")
			if err != nil {
				return out, err
			}
			record.T2b, record.Passed = out.Stewards[len(out.Stewards)-1].Ref, v.Verdict == "pass"
			out.Claims = append(out.Claims, record)
		case "stuck":
			// No round would act on a redirection after the last one.
			if n < policy.MaxRounds {
				if _, err := ask("T3"); err != nil {
					return out, err
				}
			}
		}
		if round.Status == "blocked" || out.Passed() || out.Limit != "" {
			break
		}
		if err := vision(fmt.Sprintf("vision-round-%d", n), fmt.Sprintf("round %d", n), ref, round.VisionRequests, n < policy.MaxRounds); err != nil {
			return out, err
		}
		if n == policy.MaxRounds {
			out.Limit = LimitRounds
			break
		}
		if ts != nil {
			handoff, note, err := capacityHandoff(ctx, r, *ts, last, policy.HandoffPercent)
			if err != nil {
				return out, err
			}
			if handoff {
				ts = nil
			}
			feedback = joinFeedback(&engine.Feedback{Message: note}, feedback)
		}
	}
	if ts != nil {
		if err := ts.Close(ctx, r, "investigator", last, true); err != nil {
			return out, err
		}
	}
	return out, nil
}

const rerunNote = "The previous attempt of this round failed (%s) and its work was not committed; queries it started may still be running remotely, so reuse what the inputs already hold and narrow expensive queries. "

// roundCost is the worst case of one round: its investigator Step, fact
// check, audit and two stewards (T1 and T2a after the identity round), and
// the report kept in reserve, each retried after a timeout and repaired up
// to repairBudget times, plus the fact status and observation records.
func roundCost(p RoundPolicy) (sessions, attempts int) {
	steps := 6 * (p.TimeoutRetries + 1)
	return steps, attemptsPerStep*steps + 2
}

// roundFits reports whether the run's budget still covers one more round.
func roundFits(s engine.Snapshot, p RoundPolicy) bool {
	sessions, attempts := roundCost(p)
	tries := time.Duration(p.TimeoutRetries + 1)
	return s.Policy.MaxTotalSessions-len(s.Sessions) >= sessions && s.Policy.MaxTotalAttempts-len(s.Attempts) >= attempts &&
		timeFits(s, tries*(p.RoundTimeout+p.CheckTimeout+p.AuditTimeout+2*p.StewardTimeout+p.Report.Timeout))
}

// timeFits reports whether the run deadline leaves d; running out of time
// would fail the run without a report, while a budget limit still reports.
// Callers count each Step once per timeout try, not per repair: a repair
// fixes a reported violation on the open session and has taken minutes
// live, while reserving a full Step timeout for each would end rounds hours
// before the deadline. A repair that uses its full timeout can still reach
// the run deadline, which fails the run without a report.
func timeFits(s engine.Snapshot, d time.Duration) bool {
	return s.Policy.DisableRunTimeout || time.Until(s.CreatedAt.Add(s.Policy.RunTimeout)) >= d
}

// verificationFits reports whether three verifiers and the T2b steward,
// with the report kept in reserve, each retried after a timeout and
// repaired up to repairBudget times, plus the claim and delivery records,
// fit the run budget.
func verificationFits(s engine.Snapshot, p RoundPolicy) bool {
	steps := 5 * (p.TimeoutRetries + 1)
	tries := time.Duration(p.TimeoutRetries + 1)
	return s.Policy.MaxTotalSessions-len(s.Sessions) >= steps && s.Policy.MaxTotalAttempts-len(s.Attempts) >= attemptsPerStep*steps+2 &&
		timeFits(s, tries*(p.Verification.Timeout+p.StewardTimeout+p.Report.Timeout))
}

// batchAttach is the attempt the vision batch record takes.
const batchAttach = 1

// judgeRound has an independent check judge what a round declares, counts
// rejections per item across rounds and records an item absent with a gap
// once it reaches the limit. It returns feedback for the next round.
func judgeRound(ctx context.Context, r *engine.Run, skills Skills, s0 S0, model runtime.ModelSpec, policy RoundPolicy, n int, ref contract.Ref, round Round, book *ledger) (check, status contract.Ref, supported map[string]bool, feedback *engine.Feedback, failures []RecoveryFailure, err error) {
	items := roundJudged(round)
	// The S0 facts and their check show whether a candidate stack that a
	// single-stack identity lookup verified was a supported fact.
	citable := []LabeledRef{{"intake", s0.Intake}, {"caller prompt", s0.Prompt}, {"S0 candidate facts", s0.Facts}, {"S0 fact check", s0.Check}, {"facts under review", ref}}
	for _, cited := range roundCitedInputs(round) {
		if !slices.Contains(task{Citable: citable}.inputs(), cited) {
			citable = append(citable, LabeledRef{"cited by the facts under review", cited})
		}
	}
	var ids []string
	for _, item := range items {
		ids = append(ids, item.id)
	}
	var fc FactCheck
	check, failures, err = RetryInputs(ctx, r, r.Root(), fmt.Sprintf("round-%d-fact-check", n), "check", policy.TimeoutRetries, func(ctx context.Context, s *engine.Scope, retry *engine.Feedback) (contract.Ref, error) {
		var cref contract.Ref
		var err error
		cref, fc, err = runFactCheck(ctx, r, skills, factCheck{Scope: s, Model: model, Ticket: s0.Ticket, Key: "fact-check", Round: n, Subject: ref, Citable: citable, IDs: ids, Recovery: true, Timeout: policy.CheckTimeout, Feedback: retry})
		return cref, err
	}, nil)
	if err != nil {
		return check, status, nil, nil, failures, err
	}
	supported = map[string]bool{}
	for _, item := range fc.Items {
		supported[item.ID] = item.Verdict == "supported"
	}
	fs := FactStatus{Facts: ref, Check: check, Gaps: []Gap{}}
	rejected := notSupported(fc)
	keys := map[string]string{}
	for _, j := range items {
		keys[j.id] = j.key
	}
	counted := map[string]bool{}
	for _, item := range rejected {
		// Items repeating a key count once per round.
		key := keys[item.ID]
		if counted[key] {
			continue
		}
		counted[key] = true
		if book.rejections[key]++; book.rejections[key] < policy.MaxRejections {
			continue
		}
		gap := absentGapID(fmt.Sprintf("not-accepted-r%d-", n), item.ID, fs.Gaps)
		book.absent[key] = gap
		fs.Gaps = append(fs.Gaps, Gap{ID: gap, Text: fmt.Sprintf("Item %s of round %d was not accepted by the independent check %d times and is treated as absent; last verdict %s: %s", item.ID, n, book.rejections[key], item.Verdict, item.Reason)})
	}
	if status, err = r.Root().Attach(ctx, engine.AttachSpec{Key: fmt.Sprintf("round-%d-fact-status", n), Output: contract.Spec{SchemaID: FactStatusSchema}, Data: fs}); err != nil {
		return check, status, supported, nil, failures, err
	}
	if len(rejected) == 0 {
		return check, status, supported, nil, failures, nil
	}
	message := fmt.Sprintf("The independent check of round %d did not accept: %s. Do not rely on these items; correct each with evidence that states it, or leave it.", n, rejectedReasons(rejected))
	if len(fs.Gaps) > 0 {
		message += fmt.Sprintf(" %d of them reached the rejection limit and are recorded absent in the round %d fact status.", len(fs.Gaps), n)
	}
	return check, status, supported, &engine.Feedback{Message: message, Refs: []contract.Ref{ref, check, status}}, failures, nil
}

// updateHome applies a round's home stack decisions to the runtime gate. A
// supported confirmed decision opens runtime, or keeps it open, even beside
// an unconfirmed or conflict note. Without one, any unconfirmed or conflict
// home stack decision closes runtime; that needs no judgment. A rejected
// confirmation alone changes nothing.
func updateHome(book *ledger, round Round, supported map[string]bool) {
	if round.Identity == nil {
		return
	}
	confirmed, other := "", false
	for _, d := range round.Identity.Decisions {
		switch {
		case d.Fact != "home_stack":
		case d.Status == "confirmed" && supported[d.ID]:
			confirmed = *d.Value
		case d.Status != "confirmed":
			other = true
		}
	}
	switch {
	case confirmed != "":
		book.home = confirmed
	case other:
		book.home = ""
	}
}

// roundCitedInputs lists the inputs the judged items of a round cite, so
// the check can read the evidence each item rests on.
func roundCitedInputs(v Round) []contract.Ref {
	var refs []contract.Ref
	add := func(evidence ...Evidence) {
		for _, e := range evidence {
			if e.Ref != nil && !slices.Contains(refs, *e.Ref) {
				refs = append(refs, *e.Ref)
			}
		}
	}
	for _, f := range v.FactsUpdate {
		add(f.Evidence...)
	}
	for _, a := range v.TimeAnchors {
		add(a.Evidence)
		if a.PairedEvidence != nil {
			add(*a.PairedEvidence)
		}
	}
	if v.Identity != nil {
		for _, l := range v.Identity.Lookups {
			add(l.Evidence...)
		}
	}
	return refs
}

// capacityHandoff samples the session's context usage after a round. At or
// above the threshold it closes the session strictly, so the next round
// starts fresh from committed inputs; accounting is never reset. An unknown
// usage keeps the session and says so.
func capacityHandoff(ctx context.Context, r *engine.Run, ts TaskSession, last engine.StepResult, percent float64) (bool, string, error) {
	usage, err := r.SessionContextUsage(ctx, ts.Handle)
	if err != nil {
		// SessionContextUsage marks the handle unusable and closes it.
		return false, "", err
	}
	if usage.Percent == nil {
		return false, "Context usage is unknown; this round continues in the same session without treating it as low.", nil
	}
	if *usage.Percent < percent {
		return false, "", nil
	}
	if err := ts.Close(ctx, r, "investigator", last, true); err != nil {
		return false, "", err
	}
	return true, fmt.Sprintf("The previous session reached %.0f%% context usage and was closed; this round starts in a fresh session with only the inputs.", *usage.Percent), nil
}

// joinFeedback puts the newer note first and keeps both sets of refs.
func joinFeedback(first, second *engine.Feedback) *engine.Feedback {
	switch {
	case first == nil || first.Message == "":
		return second
	case second == nil:
		return first
	}
	return &engine.Feedback{Message: first.Message + "\n\n" + second.Message, Refs: append(slices.Clone(first.Refs), second.Refs...), SourceAttemptID: first.SourceAttemptID, SourceCode: first.SourceCode}
}
