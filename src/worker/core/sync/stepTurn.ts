// ONE DEVICE'S TURN AT A READY-UP STEP: CLAIM IT, RUN IT, HAND IT BACK.
//
// Every device in a shared league takes a turn when the whole room is ready
// for the next step (draftReady.ts), and the claim decides which one runs it.
// Three rules keep a step from stranding the room or running twice:
//
// - Every network wait has a time limit. A connection restart drops the
//   requests in flight and they never answer; a turn waiting on one held its
//   device's ready-up loop for good, and the claim it left made every other
//   phone wait out the lease (a free agency room sat ten minutes on exactly
//   that). Out of time, the turn lets go and the next pass tries again. The
//   claim rules make that retry safe: the same run asking again for a claim it
//   holds gets it back (advanceClaimPolicy.ts).
// - The step itself is never cut short. Walking away from a step that is still
//   running, and letting another device take it, is how a step runs twice.
// - A step ends one of four ways, and says so. It moved the league and the
//   room has it: complete, nobody may run it again. It ran and did nothing:
//   released, anyone may run it now (this device waits a little first, so
//   another gets the first go). The room turned it down (another device ran
//   it first): dropped here, unsaved (v2/stepHold.ts), and released. It ran
//   but the room doesn't have it yet (no connection): neither - the claim
//   stays this device's while its page beats, and is another's to take once
//   that stops (claimBeat.ts).
// - While the step is this device's, the page beats its claim (stepBeat.ts),
//   so a device put away or closed mid-step hands it over in about a minute.
//
// No ties to Firestore or the league here. draftReady hands in the real calls
// and the multi-phone bench (stepTurn.room.test.ts) simulated ones, so both run
// this exact code.

// A claim, a "done" mark, a connection check: a second or two when things
// work. Twenty seconds is a request that isn't coming back.
export const TURN_NETWORK_TIMEOUT_MS = 20_000;

// A catch-up can be long and still fine (a phone back from the background
// applying a day's versions). Out of time, the turn just ends; the catch-up
// carries on, and the next pass finds it still going and waits.
export const TURN_CATCH_UP_TIMEOUT_MS = 60_000;

// A phone nobody is looking at gives the devices in use this long to take a
// step first. A hidden phone is the one iOS freezes, and a frozen phone holding
// a claim holds the room. A device in use takes a step within a few seconds of
// it coming up (its evaluate pass runs every two), so this is enough for it to
// go first without slowing a room where every phone is put away.
export const HIDDEN_CLAIM_DELAY_MS = 5_000;

// After a step ran here and did nothing (or failed part way), this device
// leaves it to the others this long before trying it again: whatever stopped
// it here (a game of its own being watched, a lock) likely still does.
export const STALLED_RETRY_MS = 15_000;

export type TurnStep = { stageKey: string; step: number; label?: string };

// What a step that ran did to the league: moved it past the step (and the
// room has it), left it where it was, was thrown away because another
// version won the room, or moved it here with the room still to hear of it.
export type TurnOutcome = "moved" | "stalled" | "discarded" | "unsent";

export type StepTurnIO = {
	ensureReady: () => Promise<unknown>;
	// A proven-live connection to the room.
	verifyConnection: () => Promise<boolean>;
	// Drained all the way to the room's head.
	catchUp: () => Promise<boolean>;
	// After the catch-up: the step is still the one to run, everyone is still
	// ready for it, and this copy of the game is still the one that syncs.
	stillDue: () => Promise<boolean>;
	claim: () => Promise<boolean>;
	// Why the last claim was refused, when known.
	claimRejection?: () => string | undefined;
	// The claim is this device's: what has to be in place before the step
	// runs (the step's writes held, the page's beat started).
	claimed?: () => Promise<void>;
	// The turn is over, whatever way (the page's beat stops).
	turnEnded?: () => void;
	run: () => Promise<void>;
	outcome: () => Promise<TurnOutcome>;
	complete: () => Promise<void>;
	release: () => Promise<void>;
	log: (event: string, data: Record<string, unknown>) => void;
};

export type TurnResult =
	// Not this pass: offline, behind the room, or the step moved on.
	| "not-ready"
	// A network wait ran out of time.
	| "timed-out"
	// Another device holds the step, or it is already done.
	| "refused"
	| TurnOutcome
	// The step threw part way, or its effect couldn't be read.
	| "failed";

export const TIMED_OUT: unique symbol = Symbol("timed out");

// The work's answer, or TIMED_OUT once `ms` passes without one. The work
// itself is not stopped (a promise can't be); its answer, if it ever comes, is
// dropped.
export const withinTime = <T>(
	work: () => Promise<T>,
	ms: number,
): Promise<T | typeof TIMED_OUT> =>
	new Promise((resolve, reject) => {
		const timer = setTimeout(() => {
			resolve(TIMED_OUT);
		}, ms);
		let promise: Promise<T>;
		try {
			promise = work();
		} catch (error) {
			clearTimeout(timer);
			reject(error);
			return;
		}
		promise.then(
			(value) => {
				clearTimeout(timer);
				resolve(value);
			},
			(error) => {
				clearTimeout(timer);
				reject(error);
			},
		);
	});

class TurnTimeout extends Error {
	readonly what: string;
	constructor(what: string) {
		super(`${what} timed out`);
		this.what = what;
	}
}

export const takeStepTurn = async (
	io: StepTurnIO,
	step: TurnStep,
	limits: { network: number; catchUp: number } = {
		network: TURN_NETWORK_TIMEOUT_MS,
		catchUp: TURN_CATCH_UP_TIMEOUT_MS,
	},
): Promise<TurnResult> => {
	const where = { stageKey: step.stageKey, step: step.step };
	const timed = async <T>(
		what: string,
		work: () => Promise<T>,
		ms: number,
	): Promise<T> => {
		const result = await withinTime(work, ms);
		if (result === TIMED_OUT) {
			io.log("phaseReady:timed-out", { ...where, what, ms });
			throw new TurnTimeout(what);
		}
		return result;
	};
	// A write after the step: best-effort, its lease covers a miss.
	const settle = async (what: string, work: () => Promise<void>) => {
		try {
			await timed(what, work, limits.network);
		} catch (error) {
			if (!(error instanceof TurnTimeout)) {
				io.log("phaseReady:settle-failed", {
					...where,
					what,
					error: String(error),
				});
			}
		}
	};

	// The advance forks the room if it runs on a stale or half-connected
	// device: a proven-live connection, a fresh read of the log head, and the
	// step re-derived from what that brought in. A catch-up that doesn't reach
	// the head (a fetch failed, pages remain, another pass is already going) is
	// a device still swallowing its backlog - re-deriving the step from that
	// would re-run history.
	try {
		await timed("ready", io.ensureReady, limits.network);
		if (!(await timed("connection", io.verifyConnection, limits.network))) {
			return "not-ready";
		}
		if (!(await timed("catch-up", io.catchUp, limits.catchUp))) {
			return "not-ready";
		}
		if (!(await timed("due", io.stillDue, limits.network))) {
			return "not-ready";
		}
		if (!(await timed("claim", io.claim, limits.network))) {
			return "refused";
		}
	} catch (error) {
		if (error instanceof TurnTimeout) {
			// A claim that timed out may have landed all the same, making this
			// device the holder of a step it isn't running. Hand it back: this
			// run never ran it, and can take it again (released or its own).
			if (error.what === "claim") {
				await settle("release", io.release);
			}
			return "timed-out";
		}
		io.log("phaseReady:turn-failed", { ...where, error: String(error) });
		return "not-ready";
	}

	// The step is this device's. From here nothing is timed but the setup.
	try {
		return await runClaimedStep(io, step, timed, settle);
	} finally {
		io.turnEnded?.();
	}
};

const runClaimedStep = async (
	io: StepTurnIO,
	step: TurnStep,
	timed: <T>(what: string, work: () => Promise<T>, ms: number) => Promise<T>,
	settle: (what: string, work: () => Promise<void>) => Promise<void>,
): Promise<TurnResult> => {
	const where = { stageKey: step.stageKey, step: step.step };
	if (io.claimed) {
		try {
			await timed("claimed", io.claimed, TURN_NETWORK_TIMEOUT_MS);
		} catch (error) {
			// (Without its beat the step keeps its lease, as claims always did.)
			io.log("phaseReady:claimed-setup-failed", {
				...where,
				error: String(error),
			});
		}
	}
	io.log("phaseReady:advance", { ...where, label: step.label });
	let ranThrough = true;
	try {
		await io.run();
	} catch (error) {
		ranThrough = false;
		io.log("phaseReady:advance-failed", { ...where, error: String(error) });
	}

	let outcome: TurnOutcome | undefined;
	try {
		outcome = await io.outcome();
	} catch {
		// Can't tell what it did: neither done nor handed back.
	}

	if (outcome === "moved") {
		await settle("complete", io.complete);
		io.log("phaseReady:advance-done", where);
		return "moved";
	}
	if (outcome === "discarded") {
		// The room turned it down and this device dropped it: sealing it would
		// leave the step done in the claim and undone in the league. Handed
		// back instead, so whoever the room still needs it from takes it at
		// once (a claim another device took over is left alone).
		io.log("phaseReady:advance-discarded", where);
		await settle("release", io.release);
		return "discarded";
	}
	if (outcome === "unsent") {
		// Run here, not in the room yet: neither done nor handed back. It goes
		// up when the connection does; if another device runs it first, the
		// room turns this one down and it is dropped.
		io.log("phaseReady:advance-unsent", where);
		return "unsent";
	}
	io.log("phaseReady:advance-stalled", {
		...where,
		ranThrough,
		known: outcome !== undefined,
	});
	// Handed back only when it ran to its end and the league plainly didn't
	// move: then it changed nothing, and anyone may run it. A step that threw
	// part way may have changed something - it keeps its claim to the lease,
	// and this run (which can take its own claim back) retries it first.
	if (ranThrough && outcome === "stalled") {
		await settle("release", io.release);
		return "stalled";
	}
	return "failed";
};

// One device's turns, one at a time, with the two waits above: a hidden
// device lets the ones in use go first, and a step that did nothing here
// waits a little before this device tries it again.
export class StepTurns {
	private running = false;
	private dueKey: string | undefined;
	private dueSince = 0;
	private backoffKey: string | undefined;
	private backoffUntil = 0;
	private refusedKey: string | undefined;

	get busy(): boolean {
		return this.running;
	}

	// The step isn't up for a turn right now (not everyone is ready, another
	// device is running it): the next time it is, its wait starts over.
	notDue() {
		this.dueKey = undefined;
	}

	async take(
		step: TurnStep,
		{ hidden, now }: { hidden: boolean; now: number },
		io: StepTurnIO,
	): Promise<TurnResult | "waiting" | "busy"> {
		if (this.running) {
			return "busy";
		}
		const key = `${step.stageKey}:${step.step}`;
		if (this.backoffKey === key && now < this.backoffUntil) {
			return "waiting";
		}
		if (this.dueKey !== key) {
			this.dueKey = key;
			this.dueSince = now;
		}
		if (hidden && now - this.dueSince < HIDDEN_CLAIM_DELAY_MS) {
			return "waiting";
		}

		this.running = true;
		try {
			const result = await takeStepTurn(io, step);
			if (result === "refused") {
				// Usually another device won the race a moment ago. A room that
				// shows everyone ready and never moves is diagnosable only by this
				// line - logged once per step, not every pass.
				if (key !== this.refusedKey) {
					this.refusedKey = key;
					io.log("phaseReady:claim-refused", {
						stageKey: step.stageKey,
						step: step.step,
						reason: io.claimRejection?.(),
					});
				}
			} else if (result === "stalled" || result === "failed") {
				this.backoffKey = key;
				this.backoffUntil = Date.now() + STALLED_RETRY_MS;
			}
			return result;
		} finally {
			this.running = false;
		}
	}
}
