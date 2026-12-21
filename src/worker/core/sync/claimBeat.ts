import {
	HOLDER_QUIET_MS,
	type AdvanceClaimDoc,
	type QuietProof,
} from "./advanceClaimPolicy.ts";

// HOW LONG THIS DEVICE HAS SEEN A STEP CLAIM'S BEAT STAND STILL.
//
// The page of the run holding a step writes a beat into the claim every few
// seconds (stepBeat.ts). Every other device notes, by its own clock, when it
// first saw the claim as it is now - same holder, same run, same step, same
// beat. A claim that hasn't changed for HOLDER_QUIET_MS is one whose holder
// is gone: it stops counting as a step being run (stepClaim.ts), and the claim
// transaction lets this device take it over (advanceClaimPolicy.ts).
//
// Only this device's own clock is used, never the holder's: a phone whose
// clock runs two minutes slow would otherwise look dead, or one that runs
// fast, alive forever. And quiet is only ever concluded from a read the
// server answered - the claim transaction's own, or a plain read draftReady
// makes once the claim has looked still for a while - never from the
// listener alone: on a phone the listener can sit silent while the claim
// beats on, and a device that took that silence for a dead holder would let
// its league mates' edits into the middle of the step.

// A server read older than this is no proof the holder is still quiet.
export const FRESH_READ_TRUST_MS = 20_000;

const identity = (claim: AdvanceClaimDoc) =>
	JSON.stringify([
		claim.draftKey,
		claim.pick,
		claim.holderId,
		claim.holderRun,
		claim.at,
		claim.completed === true,
		claim.released === true,
		claim.beat?.run,
		claim.beat?.pick,
		claim.beat?.n,
	]);

export class ClaimBeatWatch {
	private key: string | undefined;
	private since = 0;
	// When the server last answered with the claim as watched.
	private freshAt: number | undefined;

	// The claim as just heard (`fresh`: as the server just answered a read).
	// `now` is this device's clock.
	see(claim: AdvanceClaimDoc | undefined, now: number, fresh = false) {
		if (!claim) {
			this.key = undefined;
			this.freshAt = undefined;
			return;
		}
		const key = identity(claim);
		if (key !== this.key || now < this.since) {
			this.key = key;
			this.since = now;
			this.freshAt = fresh ? now : undefined;
		} else if (fresh) {
			this.freshAt = now;
		}
	}

	// The claim has looked still for long enough that a fresh read is due to
	// tell whether its holder is gone (draftReady reads it then).
	wantsFreshRead(claim: AdvanceClaimDoc | undefined, now: number): boolean {
		return (
			claim !== undefined &&
			claim.beat !== undefined &&
			!claim.completed &&
			!claim.released &&
			this.stillFor(claim, now) >= HOLDER_QUIET_MS - 5_000 &&
			(this.freshAt === undefined ||
				now - this.freshAt >= FRESH_READ_TRUST_MS / 2)
		);
	}

	// How long the claim has looked exactly like this here, or 0 when it isn't
	// the claim last seen.
	stillFor(claim: AdvanceClaimDoc | undefined, now: number): number {
		if (!claim || identity(claim) !== this.key) {
			return 0;
		}
		return Math.max(0, now - this.since);
	}

	// What the claim transaction is shown when this device has seen the
	// holder go quiet: the claim, exactly as watched.
	quietProof(
		claim: AdvanceClaimDoc | undefined,
		now: number,
	): QuietProof | undefined {
		if (
			!claim ||
			claim.beat === undefined ||
			claim.beat.n < 1 ||
			claim.completed ||
			claim.released ||
			claim.holderRun === undefined ||
			this.stillFor(claim, now) < HOLDER_QUIET_MS ||
			this.freshAt === undefined ||
			this.freshAt - this.since < HOLDER_QUIET_MS ||
			now - this.freshAt > FRESH_READ_TRUST_MS
		) {
			return undefined;
		}
		return {
			holderId: claim.holderId,
			holderRun: claim.holderRun,
			pick: claim.pick,
			at: claim.at,
			beat: { ...claim.beat },
		};
	}

	reset() {
		this.key = undefined;
		this.since = 0;
		this.freshAt = undefined;
	}
}

// This device's watch on the room's claim: fed by the claim listener
// (draftReady.ts) and by every claim transaction's own read
// (FirebaseTransport.claimDraftAdvance).
export const claimBeatWatch = new ClaimBeatWatch();
