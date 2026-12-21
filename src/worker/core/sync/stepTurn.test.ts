import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	HIDDEN_CLAIM_DELAY_MS,
	STALLED_RETRY_MS,
	StepTurns,
	TURN_NETWORK_TIMEOUT_MS,
	takeStepTurn,
	type StepTurnIO,
	type TurnOutcome,
} from "./stepTurn.ts";

const never = () => new Promise<never>(() => {});

const makeIO = (over: Partial<StepTurnIO> = {}) => {
	const calls: string[] = [];
	const lines: { event: string; data: Record<string, unknown> }[] = [];
	const io: StepTurnIO = {
		ensureReady: async () => {
			calls.push("ready");
		},
		verifyConnection: async () => {
			calls.push("connection");
			return true;
		},
		catchUp: async () => {
			calls.push("catchUp");
			return true;
		},
		stillDue: async () => {
			calls.push("due");
			return true;
		},
		claim: async () => {
			calls.push("claim");
			return true;
		},
		run: async () => {
			calls.push("run");
		},
		outcome: async (): Promise<TurnOutcome> => "moved",
		complete: async () => {
			calls.push("complete");
		},
		release: async () => {
			calls.push("release");
		},
		log: (event, data) => {
			lines.push({ event, data });
		},
		...over,
	};
	return { io, calls, lines };
};

const STEP = { stageKey: "2026-8", step: 993, label: "Next day (7 left)" };

describe("takeStepTurn", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
	});

	test("claims, runs, and marks a step that moved the league done", async () => {
		const { io, calls } = makeIO();
		assert.strictEqual(await takeStepTurn(io, STEP), "moved");
		assert.deepStrictEqual(calls, [
			"ready",
			"connection",
			"catchUp",
			"due",
			"claim",
			"run",
			"complete",
		]);
	});

	test("a refused claim runs nothing", async () => {
		const { io, calls } = makeIO({ claim: async () => false });
		assert.strictEqual(await takeStepTurn(io, STEP), "refused");
		assert.notInclude(calls, "run");
	});

	test("a catch-up that doesn't reach the head runs nothing", async () => {
		const { io, calls } = makeIO({ catchUp: async () => false });
		assert.strictEqual(await takeStepTurn(io, STEP), "not-ready");
		assert.notInclude(calls, "claim");
	});

	test("REGRESSION: a claim that never answers lets go after the time limit, and hands back whatever landed", async () => {
		const { io, calls, lines } = makeIO({ claim: never });
		const turn = takeStepTurn(io, STEP);
		await vi.advanceTimersByTimeAsync(TURN_NETWORK_TIMEOUT_MS);
		assert.strictEqual(await turn, "timed-out");
		assert.include(calls, "release");
		assert.notInclude(calls, "run");
		assert.isTrue(
			lines.some(
				(l) => l.event === "phaseReady:timed-out" && l.data.what === "claim",
			),
		);
	});

	test("REGRESSION: a done mark that never answers doesn't hold the device", async () => {
		const { io } = makeIO({ complete: never });
		const turn = takeStepTurn(io, STEP);
		await vi.advanceTimersByTimeAsync(TURN_NETWORK_TIMEOUT_MS);
		assert.strictEqual(await turn, "moved");
	});

	test("a hung connection check, or catch-up, ends the turn", async () => {
		for (const over of [
			{ ensureReady: never },
			{ verifyConnection: never },
			{ catchUp: never },
			{ stillDue: never },
		]) {
			const { io, calls } = makeIO(over);
			const turn = takeStepTurn(io, STEP);
			await vi.advanceTimersByTimeAsync(60_000);
			assert.strictEqual(await turn, "timed-out");
			assert.notInclude(calls, "claim");
		}
	});

	test("the step itself is never timed: a long one runs to its end", async () => {
		const { io, calls } = makeIO({
			run: () =>
				new Promise<void>((resolve) => {
					setTimeout(resolve, 9 * 60_000);
				}),
		});
		const turn = takeStepTurn(io, STEP);
		await vi.advanceTimersByTimeAsync(9 * 60_000);
		assert.strictEqual(await turn, "moved");
		assert.include(calls, "complete");
	});

	test("a step that ran and didn't move the league is handed back", async () => {
		const { io, calls } = makeIO({ outcome: async () => "stalled" });
		assert.strictEqual(await takeStepTurn(io, STEP), "stalled");
		assert.include(calls, "release");
		assert.notInclude(calls, "complete");
	});

	test("a step that threw part way keeps its claim (it may have changed something)", async () => {
		const { io, calls } = makeIO({
			run: async () => {
				throw new Error("boom");
			},
			outcome: async () => "stalled",
		});
		assert.strictEqual(await takeStepTurn(io, STEP), "failed");
		assert.notInclude(calls, "release");
		assert.notInclude(calls, "complete");
	});

	test("a step whose effect can't be read is neither done nor handed back", async () => {
		const { io, calls } = makeIO({
			outcome: async () => {
				throw new Error("no stage");
			},
		});
		assert.strictEqual(await takeStepTurn(io, STEP), "failed");
		assert.notInclude(calls, "release");
		assert.notInclude(calls, "complete");
	});

	test("a step the room turned down is dropped here and handed back, never sealed", async () => {
		const { io, calls } = makeIO({ outcome: async () => "discarded" });
		assert.strictEqual(await takeStepTurn(io, STEP), "discarded");
		assert.include(calls, "release");
		assert.notInclude(calls, "complete");
	});

	test("a step the room doesn't have yet is neither sealed nor handed back", async () => {
		const { io, calls } = makeIO({ outcome: async () => "unsent" });
		assert.strictEqual(await takeStepTurn(io, STEP), "unsent");
		assert.notInclude(calls, "release");
		assert.notInclude(calls, "complete");
	});

	test("the step's setup runs once the claim is granted, and the turn's end after it whatever happens", async () => {
		const order: string[] = [];
		const { io } = makeIO({
			claim: async () => {
				order.push("claim");
				return true;
			},
			claimed: async () => {
				order.push("claimed");
			},
			run: async () => {
				order.push("run");
				throw new Error("boom");
			},
			outcome: async () => "stalled",
			turnEnded: () => {
				order.push("ended");
			},
		});
		assert.strictEqual(await takeStepTurn(io, STEP), "failed");
		assert.deepStrictEqual(order, ["claim", "claimed", "run", "ended"]);
	});

	test("a refused claim sets nothing up", async () => {
		const order: string[] = [];
		const { io } = makeIO({
			claim: async () => false,
			claimed: async () => {
				order.push("claimed");
			},
			turnEnded: () => {
				order.push("ended");
			},
		});
		assert.strictEqual(await takeStepTurn(io, STEP), "refused");
		assert.deepStrictEqual(order, []);
	});

	test("a setup that never answers doesn't hold the step back", async () => {
		const { io, calls } = makeIO({ claimed: never });
		const turn = takeStepTurn(io, STEP);
		await vi.advanceTimersByTimeAsync(TURN_NETWORK_TIMEOUT_MS + 1);
		assert.strictEqual(await turn, "moved");
		assert.include(calls, "run");
	});
});

describe("StepTurns", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.useRealTimers();
	});

	test("one turn at a time", async () => {
		const turns = new StepTurns();
		let finish: () => void = () => {};
		const { io } = makeIO({
			run: () =>
				new Promise<void>((resolve) => {
					finish = resolve;
				}),
		});
		const first = turns.take(STEP, { hidden: false, now: Date.now() }, io);
		await vi.advanceTimersByTimeAsync(0);
		assert.isTrue(turns.busy);
		assert.strictEqual(
			await turns.take(STEP, { hidden: false, now: Date.now() }, io),
			"busy",
		);
		finish();
		assert.strictEqual(await first, "moved");
		assert.isFalse(turns.busy);
	});

	test("a hidden device lets the others go first", async () => {
		const turns = new StepTurns();
		const { io, calls } = makeIO();
		const start = Date.now();
		assert.strictEqual(
			await turns.take(STEP, { hidden: true, now: start }, io),
			"waiting",
		);
		assert.strictEqual(
			await turns.take(
				STEP,
				{ hidden: true, now: start + HIDDEN_CLAIM_DELAY_MS - 1 },
				io,
			),
			"waiting",
		);
		assert.lengthOf(calls, 0);
		assert.strictEqual(
			await turns.take(
				STEP,
				{ hidden: true, now: start + HIDDEN_CLAIM_DELAY_MS },
				io,
			),
			"moved",
		);
	});

	test("a step that stopped being due starts its wait over", async () => {
		const turns = new StepTurns();
		const { io } = makeIO();
		const start = Date.now();
		await turns.take(STEP, { hidden: true, now: start }, io);
		turns.notDue();
		assert.strictEqual(
			await turns.take(
				STEP,
				{ hidden: true, now: start + HIDDEN_CLAIM_DELAY_MS },
				io,
			),
			"waiting",
		);
	});

	test("after a step did nothing here, this device waits before trying it again", async () => {
		const turns = new StepTurns();
		const { io } = makeIO({ outcome: async () => "stalled" });
		assert.strictEqual(
			await turns.take(STEP, { hidden: false, now: Date.now() }, io),
			"stalled",
		);
		assert.strictEqual(
			await turns.take(STEP, { hidden: false, now: Date.now() }, io),
			"waiting",
		);
		await vi.advanceTimersByTimeAsync(STALLED_RETRY_MS);
		assert.strictEqual(
			await turns.take(STEP, { hidden: false, now: Date.now() }, io),
			"stalled",
		);
		// Another step is not held back.
		assert.strictEqual(
			await turns.take(
				{ ...STEP, step: 994 },
				{ hidden: false, now: Date.now() },
				io,
			),
			"stalled",
		);
	});

	test("a refused claim is logged once per step, with why", async () => {
		const turns = new StepTurns();
		const { io, lines } = makeIO({
			claim: async () => false,
			claimRejection: () => "lease-held",
		});
		for (let i = 0; i < 3; i++) {
			await turns.take(STEP, { hidden: false, now: Date.now() }, io);
		}
		const refused = lines.filter((l) => l.event === "phaseReady:claim-refused");
		assert.lengthOf(refused, 1);
		assert.strictEqual(refused[0]!.data.reason, "lease-held");
	});
});
