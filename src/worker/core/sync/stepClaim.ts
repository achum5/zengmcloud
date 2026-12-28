import { getRoomClockOffset } from "../../../common/roomClock.ts";
import type { AdvanceClaimDoc } from "./advanceClaimPolicy.ts";
import { claimBeatWatch } from "./claimBeat.ts";

// A STEP ANOTHER DEVICE IS RUNNING. A ready-up step (a pick, a phase change,
// a free agency day) is run by whichever device wins its claim, which can be a
// league mate's phone rather than the one in charge of simming - and only the
// device in charge can stamp the room busy. So the claim itself is the busy
// signal: while another device holds one it hasn't completed, within its
// lease, league mates' edits wait, and the Play menu on the device in charge
// doesn't run the same step alongside it. Fed by draftReady's listener on the
// claim document.
//
// ONLY THE STEP THE LEAGUE IS ON. A claim's "done" mark is a second write
// after the step's version, and it can be lost - a connection restart drops
// it, the phone is put away. The league itself is the truth: a device that is
// caught up with the room and already sees the league past the claimed step
// has the step's result, so nobody is running it. A free agency room once
// showed "Simming..." for ten minutes over a day that had been published
// eleven seconds after it was claimed.
//
// ONLY WHILE ITS HOLDER IS THERE. The holder's page beats the claim while
// the step runs (stepBeat.ts); a claim whose beat this device has seen stand
// still for HOLDER_QUIET_MS (claimBeat.ts) is a step nobody is running - a
// phone put away or closed mid-step - and the room goes on without it.

// Where this device's league stands in ready-up order: its season and phase,
// and the next step of that stage when it has one (draftReady.ts
// readyPosition).
export type ReadyPosition = { season: number; phase: number; step?: number };

// How long a position read by draftReady's evaluate pass is trusted. The pass
// runs every couple of seconds; a position older than this may be one the
// league has since left, so it goes unused rather than misread.
export const POSITION_TRUST_MS = 15_000;

// "2026-8" -> season 2026, phase 8 (draftReady's stageKeyNow; phases below
// zero are the expansion and fantasy drafts, "2026--2").
const parseStageKey = (
	key: string,
): { season: number; phase: number } | undefined => {
	const match = /^(-?\d+)-(-?\d+)$/.exec(key);
	if (!match) {
		return undefined;
	}
	return { season: Number(match[1]), phase: Number(match[2]) };
};

// The league at `position` is already past the claim's step: it has that
// step's result. Only ever true when that is certain - an unknown order says
// no, and the claim keeps counting as busy.
export const claimBehind = (
	claim: Pick<AdvanceClaimDoc, "draftKey" | "pick">,
	position: ReadyPosition,
): boolean => {
	const stage = parseStageKey(claim.draftKey);
	if (!stage) {
		return false;
	}
	if (stage.season === position.season && stage.phase === position.phase) {
		return position.step !== undefined && claim.pick < position.step;
	}
	// The expansion and fantasy drafts sit outside the season's phase order.
	if (stage.phase < 0 || position.phase < 0) {
		return false;
	}
	return (
		stage.season < position.season ||
		(stage.season === position.season && stage.phase < position.phase)
	);
};

// The claim, if it is a step another device is running right now. `position`
// is where this device's league stands, given only when it can be trusted
// (caught up with the room, not restoring after a discarded advance).
export const runningClaim = (
	claim: AdvanceClaimDoc | undefined,
	{
		clientId,
		now,
		leaseMs,
		position,
		quiet = false,
	}: {
		clientId: string;
		// By the room's clock, as the claim is.
		now: number;
		leaseMs: number;
		position?: ReadyPosition;
		// Its holder has stopped beating (claimBeat.ts).
		quiet?: boolean;
	},
): AdvanceClaimDoc | undefined => {
	if (
		claim === undefined ||
		claim.completed ||
		claim.released ||
		claim.holderId === clientId ||
		now - claim.at > leaseMs ||
		quiet ||
		(position !== undefined && claimBehind(claim, position))
	) {
		return undefined;
	}
	return claim;
};

let claim: AdvanceClaimDoc | undefined;
let leaseMs = 0;
let position: { at: number; value: ReadyPosition } | undefined;

// `fresh`: the server's answer to a read, not a listener's word.
export const setStepClaim = (
	doc: AdvanceClaimDoc | undefined,
	lease: number,
	fresh = false,
) => {
	claim = doc;
	leaseMs = lease;
	claimBeatWatch.see(doc, Date.now(), fresh);
};

export const clearStepClaim = () => {
	claim = undefined;
	position = undefined;
	claimBeatWatch.reset();
};

// The claim as last heard, whatever it says (draftReady reads it to decide
// whether working out its position is worth a read).
export const currentStepClaim = (): AdvanceClaimDoc | undefined => claim;

// Where this device's league stands, as of `now` (draftReady's evaluate pass).
export const setReadyPosition = (value: ReadyPosition, now = Date.now()) => {
	position = { at: now, value };
};

export const clearReadyPosition = () => {
	position = undefined;
};

// The step another device claimed and is still running, if one is.
// `trustPosition`: this device is caught up with the room and not restoring,
// so its own league says which steps are already done.
export const foreignStepClaim = (
	clientId: string,
	now = Date.now(),
	trustPosition = false,
): AdvanceClaimDoc | undefined =>
	runningClaim(claim, {
		clientId,
		now: now + getRoomClockOffset(),
		leaseMs,
		position:
			trustPosition &&
			position !== undefined &&
			now - position.at <= POSITION_TRUST_MS &&
			now >= position.at
				? position.value
				: undefined,
		quiet: claimBeatWatch.quietProof(claim, now) !== undefined,
	});

// The claim's holder has stopped beating, as this device has watched it.
export const stepClaimQuiet = (now = Date.now()): boolean =>
	claimBeatWatch.quietProof(claim, now) !== undefined;
