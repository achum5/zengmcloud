// The decision rule for claimDraftAdvance, extracted pure so it's unit-testable
// (the Firestore transaction in FirebaseTransport just applies it).
//
// The claim doc is a per-room mutex AND a monotonic fence. The original
// lease-only design guarded exactly one (stage, step) pair for 90s - which
// stopped two caught-up devices from simming the SAME step, but let a STALE
// device claim any OLD step minutes later without even colliding. That's how a
// device that rejoined ~20 free-agency days behind re-claimed long-finished
// day-steps (everyone's ready-through entries still covered them) and re-simmed
// them, publishing regressed daysLeft/roster state as brand-new history and
// dragging the whole room back to a state days older than where the real sim
// had gotten to.
//
// The fence: within a stage (draftKey), the highest step ever claimed is a
// high-water mark. A step BELOW it is history and can never be claimed again,
// no matter how stale the asker. The newest step can be re-claimed only for
// recovery: its lease expired without completion (the holder crashed
// mid-advance), or its completion has stood for the reclaim grace while the
// room still derives the step (the completion was false - the "advance" never
// moved the world).

export type AdvanceClaimDoc = {
	holderId: string;
	draftKey: string;
	pick: number;
	at: number;
	// Highest step ever claimed within draftKey. Old docs (pre-fence) lack it;
	// their `pick` serves as the mark.
	maxPick?: number;
	// Set by completeDraftAdvance once the claimed step's advance finished, which
	// closes the crash-recovery re-claim window for it.
	completed?: boolean;
	// Set alongside completed by clients that only complete a step once they
	// have seen the world move past it (draftReady's advanceTookEffect). Such a
	// completion is never false, so the step is never re-claimable.
	verified?: boolean;
	// The run of the app that made the claim (one start of its worker,
	// instanceOwner.ts). The uid alone can't say which copy of the game on a
	// device asked; the run can. Docs from older clients lack it.
	holderRun?: string;
	// Set by the holder when the step it claimed ran and did nothing (the world
	// didn't move past it): the step is free again at once, for any device,
	// rather than after its lease.
	released?: boolean;
	// The holder's page saying the step is still being run: written at the
	// claim (n 0) and every few seconds after by the page of the run that
	// holds it (stepBeat.ts), which keeps going while the game itself is too
	// busy thinking to write anything. A claim whose beat stops is a step
	// nobody is running any more (claimBeat.ts). Claims from older clients
	// carry none, and keep their lease.
	beat?: ClaimBeat;
};

export type ClaimBeat = { run: string; pick: number; n: number };

// How long a holder's beat may stand still before its step is taken for
// abandoned. Its page beats every ten seconds; a desktop tab nobody is
// looking at may run its timers only once a minute. A phone put away stops
// beating at once (iOS freezes the page), and so does an app that was closed.
export const HOLDER_QUIET_MS = 75_000;

// What the asker saw: the claim's beat, unchanged for at least
// HOLDER_QUIET_MS by the asker's own clock (claimBeat.ts). Read against the
// claim as the transaction reads it, so a beat that has moved on since, or a
// claim made again, is never taken for a quiet one - and no two devices'
// clocks are ever compared.
export type QuietProof = {
	holderId: string;
	holderRun: string;
	pick: number;
	at: number;
	beat: ClaimBeat;
};

// Who is asking: the device (its uid, which the rules make every write carry)
// and the run of the app on it. `goneRun`: an earlier run of the app on this
// same device that the asker has seen is gone (runAlive.ts) - the app was
// closed and opened again while that run held a step.
export type ClaimAsker = {
	holderId: string;
	holderRun: string;
	goneRun?: string;
	quiet?: QuietProof;
};

// The claim's holder has gone quiet: the asker watched its beat stand still
// for HOLDER_QUIET_MS, and the claim is still exactly what it watched. Only a
// holder whose page has beaten at least once (n 1 is sent the moment the
// step starts) can go quiet: one whose page never could (no page, the write
// refused) keeps its lease, as claims always did, rather than having a slow
// step taken from it again and again.
export const isQuietHolderClaim = (
	existing: AdvanceClaimDoc,
	quiet: QuietProof | undefined,
): boolean =>
	quiet !== undefined &&
	existing.beat !== undefined &&
	existing.beat.n >= 1 &&
	existing.holderRun !== undefined &&
	existing.holderId === quiet.holderId &&
	existing.holderRun === quiet.holderRun &&
	existing.pick === quiet.pick &&
	existing.at === quiet.at &&
	existing.beat.run === quiet.beat.run &&
	existing.beat.pick === quiet.beat.pick &&
	existing.beat.n === quiet.beat.n;

// The claim is this very run's own. A claim transaction whose commit landed
// but whose reply was lost is retried by Firestore, and the retry reads the
// claim it just wrote; a claim request that timed out here may have landed
// too. Either way the run asking again is the run that holds it and hasn't
// run the step - it gets it back, instead of locking itself (and the room)
// out until the lease runs out. Another copy of the game on the same device
// is another run, and gets no such pass.
export const isOwnRunClaim = (
	existing: Pick<AdvanceClaimDoc, "holderId" | "holderRun">,
	asker: Partial<ClaimAsker>,
): boolean =>
	asker.holderRun !== undefined &&
	existing.holderRun === asker.holderRun &&
	existing.holderId === asker.holderId;

export type AdvanceClaimDecision =
	| { grant: true; maxPick: number }
	| { grant: false; reason: string };

// The claim was made by a run of the app on the asker's own device that is
// gone: closed, or reloaded, while it held the step. Nothing of that run can
// publish any more, and what it had not yet saved went with it, so its step
// is free for the run that replaced it - at once, not after the lease. Only
// the device itself can know this (a run's lock lives on the device, and
// only its own uid can name its runs), so no other device is ever let in by
// it.
export const isGoneOwnDeviceClaim = (
	existing: Pick<AdvanceClaimDoc, "holderId" | "holderRun">,
	asker: Partial<ClaimAsker>,
): boolean =>
	asker.goneRun !== undefined &&
	asker.holderId !== undefined &&
	existing.holderRun !== undefined &&
	existing.holderRun === asker.goneRun &&
	existing.holderRun !== asker.holderRun &&
	existing.holderId === asker.holderId;

// How long a COMPLETED newest step stays sealed before it can be re-claimed.
//
// Why a completed step is re-claimable at all: an advance can resolve without
// doing anything - the winner's sim lock was held, its day-claim was refused,
// its stop-crossing permission was consumed by a concurrent single-game sim -
// and marking such a step completed seals it: every device shows the whole
// room ready and nothing ever advances again. A live league wedged exactly
// this way at a day-15 stop. draftReady now verifies the world moved before
// completing, but a seal written by an older client (or any future bug of the
// same shape) must not be a permanent dead end.
//
// Why re-claiming is safe: a device only asks to claim a step it still
// DERIVES from its own world, and the preflight in draftReady catches up to
// the live log head seconds before asking. A truly-run step is published to
// the log BEFORE its completion mark is written, so by the time completed can
// be read, a caught-up device derives the NEXT step and never asks for this
// one again. An ask for a completed step long after the claim is therefore
// evidence the completion was false. The grace covers the near window - an
// ask whose catch-up raced the publish, plus device clock skew.
export const COMPLETED_RECLAIM_GRACE_MS = 5 * 60_000;

export const decideAdvanceClaim = (
	existing: AdvanceClaimDoc | undefined,
	ask: {
		draftKey: string;
		pick: number;
		now: number;
		leaseMs: number;
	} & Partial<ClaimAsker>,
): AdvanceClaimDecision => {
	// No claim yet, or a claim from a different stage: the fence resets with the
	// stage (stage keys carry season+phase, so steps only compare within one).
	if (!existing || existing.draftKey !== ask.draftKey) {
		return { grant: true, maxPick: ask.pick };
	}

	const maxPick =
		typeof existing.maxPick === "number" ? existing.maxPick : existing.pick;

	// A step below the high-water mark is already-run history. Only a stale
	// device would ask for it; granting would re-sim finished steps and publish
	// regressed state on top of the room's real history.
	if (ask.pick < maxPick) {
		return { grant: false, reason: "step-already-run" };
	}

	if (ask.pick === maxPick) {
		// The newest claimed step. Completed → it ran to the end; re-running it
		// would duplicate it (a caught-up device would be asking for the NEXT
		// step, so this asker is stale by one) - EXCEPT when the room is still
		// deriving this step long after the claim, which means the completion
		// was false and honoring it forever wedges the league. See
		// COMPLETED_RECLAIM_GRACE_MS.
		if (existing.completed) {
			// A completion its holder saw take effect is the truth: whoever still
			// derives this step is out of date, however long it has been. The
			// grace below once let an out-of-date copy of the game re-run the last
			// day of free agency, and the season rollover with it, five minutes
			// after both had happened.
			if (existing.verified) {
				return { grant: false, reason: "step-completed" };
			}
			if (ask.now - existing.at >= COMPLETED_RECLAIM_GRACE_MS) {
				return { grant: true, maxPick };
			}
			return { grant: false, reason: "step-completed" };
		}
		// The asker's own claim, from this same run: it holds the step and
		// hasn't run it (see isOwnRunClaim).
		if (existing.pick === ask.pick && isOwnRunClaim(existing, ask)) {
			return { grant: true, maxPick };
		}
		// Held by a run of the app on this same device that has since died
		// (see isGoneOwnDeviceClaim).
		if (existing.pick === ask.pick && isGoneOwnDeviceClaim(existing, ask)) {
			return { grant: true, maxPick };
		}
		// Handed back by its holder: the step ran and the world didn't move.
		if (existing.released) {
			return { grant: true, maxPick };
		}
		// Its holder stopped beating: put away, closed or dead mid-step. A
		// holder that was only slow and comes back finds its version refused
		// by the room and drops it (its step's writes were never saved -
		// engine.ts step hold), so taking over can't run a step twice.
		if (isQuietHolderClaim(existing, ask.quiet)) {
			return { grant: true, maxPick };
		}
		// Still leased → its holder is presumably mid-advance.
		if (ask.now - existing.at < ask.leaseMs) {
			return { grant: false, reason: "lease-held" };
		}
		// Lease lapsed without completion: the holder crashed mid-advance.
		// Re-claimable so the room isn't wedged forever.
		return { grant: true, maxPick };
	}

	// A genuinely newer step. The previous step's advance published state that
	// made this step derivable, so progress must not be blocked on its
	// completion mark (which is best-effort).
	return { grant: true, maxPick: ask.pick };
};

// The claim document a granted ask writes, or why the ask was refused. The
// Firestore transaction (FirebaseTransport.claimDraftAdvance) writes exactly
// this, and so does the multi-phone bench (stepTurn.room.test.ts).
export const claimAdvance = (
	existing: AdvanceClaimDoc | undefined,
	ask: {
		draftKey: string;
		pick: number;
		now: number;
		leaseMs: number;
		holderId: string;
		holderRun?: string;
		goneRun?: string;
		quiet?: QuietProof;
	},
): { doc: AdvanceClaimDoc } | { refused: string } => {
	const decision = decideAdvanceClaim(existing, ask);
	if (!decision.grant) {
		return { refused: decision.reason };
	}
	return {
		doc: {
			holderId: ask.holderId,
			...(ask.holderRun !== undefined ? { holderRun: ask.holderRun } : {}),
			draftKey: ask.draftKey,
			pick: ask.pick,
			at: ask.now,
			maxPick: decision.maxPick,
			completed: false,
			// A run that can beat says so from the start: a claim that never
			// beats again after this is one whose holder went before its page
			// could.
			...(ask.holderRun !== undefined
				? { beat: { run: ask.holderRun, pick: ask.pick, n: 0 } }
				: {}),
		},
	};
};

// A holder settling its claim: done (the step moved the league) or handed back
// (it ran and didn't). Only the asker's own open claim on that step is
// touched - never another device's, nor another run's on the same device, nor
// one already done. Undefined: nothing to write.
export const settleAdvanceClaim = (
	existing: AdvanceClaimDoc | undefined,
	who: {
		draftKey: string;
		pick: number;
		holderId: string;
		holderRun?: string;
	},
	mark: { completed: true; verified: true } | { released: true },
): AdvanceClaimDoc | undefined => {
	if (
		!existing ||
		existing.draftKey !== who.draftKey ||
		existing.pick !== who.pick ||
		existing.holderId !== who.holderId ||
		(existing.holderRun !== undefined &&
			existing.holderRun !== who.holderRun) ||
		existing.completed
	) {
		return undefined;
	}
	return { ...existing, ...mark };
};
