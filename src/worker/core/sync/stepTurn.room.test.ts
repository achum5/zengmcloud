import {
	afterEach,
	assert,
	beforeEach,
	describe,
	expect,
	test,
	vi,
} from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import {
	claimAdvance,
	settleAdvanceClaim,
	type AdvanceClaimDoc,
} from "./advanceClaimPolicy.ts";
import { runningClaim, type ReadyPosition } from "./stepClaim.ts";
import { ClaimBeatWatch } from "./claimBeat.ts";
import { STEP_BEAT_MS } from "../../../common/stepBeat.ts";
import { StepTurns, type StepTurnIO, type TurnOutcome } from "./stepTurn.ts";

// THE MULTI-PHONE BENCH. Several simulated phones share one simulated room and
// take a league through a draft, a whole free agency and the start of the next
// season, one ready-up step at a time. Each phone runs the real step turn
// (stepTurn.ts), the real claim rules and documents (advanceClaimPolicy.ts),
// and the real busy check (stepClaim.ts); only the network and the league are
// simulated. The room keeps versions the way the real one does - a step's
// version lands only on the version its phone ran it from, otherwise it is
// thrown away and that phone restores (which, with no checkpoints, is a phone
// that needs repair).
//
// The scripts throw at it what phones do: replies lost, requests that never
// answer, connection restarts, phones hidden, frozen mid-step, closed, or
// unable to run a step. After each, the room must have every step exactly
// once, in order; no phone may be left needing repair; and the longest wait
// between steps must stay inside what the design promises.
//
// Since 12-21 each phone's page also beats the claim it holds while the step
// runs (stepBeat.ts) - the page goes on while the game is busy, and stops when
// the phone is frozen or the app closed - and every phone watches the claim
// it hears (claimBeat.ts). And a phone's step is saved only once the room has
// taken it (v2/stepHold.ts): a step the room turns down is dropped and the
// phone reads its league back, with nothing to repair.

// A league with the smart CPU on (advanceLease.ts SMART_CPU_LEASE_MS).
const LEASE = 10 * 60_000;
// draftReady's evaluate pass.
const EVALUATE_MS = 2_000;

type Step = { stageKey: string; step: number };

const PLAN: Step[] = [
	...Array.from({ length: 6 }, (_, i) => ({ stageKey: "2026-5", step: i + 1 })),
	...Array.from({ length: 30 }, (_, i) => ({
		stageKey: "2026-8",
		step: 971 + i,
	})),
	{ stageKey: "2027-0", step: 1 },
];

const keyOf = (s: Step) => `${s.stageKey}:${s.step}`;

// Where a league that has run `index` steps of the plan stands.
const positionAt = (index: number): ReadyPosition => {
	const next = PLAN[index];
	if (!next) {
		return { season: 2027, phase: 1 };
	}
	const [season, phase] = next.stageKey.split("-").map(Number) as [
		number,
		number,
	];
	return { season, phase, step: next.step };
};

type Fault =
	// Lands at the server, the answer never arrives (a connection restart
	// dropped it).
	| "drop-reply"
	// Lands, the answer is lost, and Firestore retries the transaction: the
	// retry reads the write it just made.
	| "lost-reply-retry"
	// Never leaves; never answers.
	| "hang"
	// Refused by the network; the call fails cleanly.
	| "fail";

type CallKind =
	| "ready"
	| "verify"
	| "catchUp"
	| "claim"
	| "complete"
	| "release"
	| "beat"
	| "read";

const never = <T>() => new Promise<T>(() => {});
const sleep = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

class Room {
	steps: (Step & { by: string; at: number })[] = [];
	claim: AdvanceClaimDoc | undefined;
	devices: Phone[] = [];
	startedAt = Date.now();
	onPublish: ((by: Phone, index: number) => void) | undefined;

	get version() {
		return this.steps.length;
	}

	// A version lands only on the version its phone ran it from.
	publish(by: Phone, base: number, step: Step): boolean {
		if (base !== this.version) {
			return false;
		}
		this.steps.push({ ...step, by: by.id, at: Date.now() });
		this.notify();
		this.onPublish?.(by, this.steps.length - 1);
		return true;
	}

	writeClaim(doc: AdvanceClaimDoc) {
		this.claim = { ...doc };
		this.notify();
	}

	// Listeners hear the room a moment later.
	notify() {
		for (const device of this.devices) {
			setTimeout(() => {
				device.hear();
			}, 150);
		}
	}

	// The longest wait from one step to the next.
	longestWait(): number {
		let longest = 0;
		for (let i = 1; i < this.steps.length; i++) {
			longest = Math.max(longest, this.steps[i]!.at - this.steps[i - 1]!.at);
		}
		return longest;
	}

	// For a failing script: when each step landed, and who ran it.
	timeline(): string {
		return this.steps
			.map((s) => `${s.at - this.startedAt}ms ${keyOf(s)} ${s.by}`)
			.join("\n");
	}
}

type PhoneOptions = {
	id: string;
	// How long a step takes to run here.
	runMs?: number;
	// One network hop, low to high.
	latency?: [number, number];
	hidden?: boolean;
	// A step this phone claims does nothing (its own game is on, a lock).
	cannotRun?: boolean;
	// The faults to throw at a call, if any.
	fault?: (kind: CallKind) => Fault | undefined;
	// The run id this phone claims with; undefined = an older client that
	// sends none.
	run?: string | null;
	// The busy check as it was: any open claim within its lease, whether or
	// not the league is already past its step.
	oldBusyRule?: boolean;
	// This phone can't tell its own dead runs from live ones (no Web Locks):
	// a reopened app waits out its old run's lease, as before.
	noRunLocks?: boolean;
	// Before 12-21's fixes 2 and 3: no page beat, and a step saved as soon as
	// it ran - so a step the room turned down left the phone needing repair,
	// and a step that went up just as the app closed went up again from the
	// next start.
	before1221?: boolean;
};

class Phone {
	readonly id: string;
	run: string | undefined;
	// Runs of the app on this phone that have died (runAlive.ts).
	readonly goneRuns = new Set<string>();
	readonly noRunLocks: boolean;
	readonly before1221: boolean;
	// The claim as heard, watched for a holder gone quiet.
	readonly watch = new ClaimBeatWatch();
	// The page's beat, while a step of this run's is its own.
	private beating: { run: string; pick: number; n: number } | undefined;
	// Steps dropped cleanly (turned down by the room) and steps published
	// twice (before1221 only).
	reverts = 0;
	// Set by a script: the app closes right after the step's version lands,
	// before the phone hears back.
	closeOnPublish: ((index: number) => boolean) | undefined;
	private publishedUnsaved: { step: Step } | undefined;
	private reopens = 0;
	applied = 0;
	knownHead = 0;
	claimSeen: AdvanceClaimDoc | undefined;
	restoring = false;
	hidden: boolean;
	offline = false;
	cannotRun: boolean;
	readonly oldBusyRule: boolean;
	frozen = false;
	runMs: number;
	// Steps run here and kept.
	ran: string[] = [];
	// Steps run here, turned down by the room and dropped unsaved.
	dropped: string[] = [];
	discards = 0;
	running = false;
	lines: string[] = [];
	// Called as a step starts running here (scripts freeze a phone mid-step).
	onRunStart: ((index: number) => void) | undefined;
	turns = new StepTurns();
	private thaw: (() => void)[] = [];
	private epoch = 0;
	private lastRejection: string | undefined;
	private lastOutcome: TurnOutcome = "stalled";
	private readonly random: () => number;
	private readonly latency: [number, number];
	private readonly fault: (kind: CallKind) => Fault | undefined;
	private readonly oneShot = new Map<CallKind, Fault>();
	private readonly room: Room;

	constructor(room: Room, options: PhoneOptions, seed: number) {
		this.room = room;
		this.id = options.id;
		this.run =
			options.run === null ? undefined : (options.run ?? `${options.id}-run`);
		this.hidden = options.hidden ?? false;
		this.cannotRun = options.cannotRun ?? false;
		this.oldBusyRule = options.oldBusyRule ?? false;
		this.noRunLocks = options.noRunLocks ?? false;
		this.before1221 = options.before1221 ?? false;
		this.runMs = options.runMs ?? 1_000;
		this.latency = options.latency ?? [50, 250];
		this.fault = options.fault ?? (() => undefined);
		this.random = makeSeededRandom(seed);
	}

	start(offset: number) {
		setTimeout(() => {
			setInterval(() => {
				void this.evaluate();
			}, EVALUATE_MS);
			// The page's own timer: the beat.
			setInterval(() => {
				void this.beat();
			}, STEP_BEAT_MS);
		}, offset);
	}

	// One beat of the page, written as the room's rules allow: only onto a
	// claim this phone holds.
	private async beat() {
		const beating = this.beating;
		if (!beating || this.frozen || this.offline) {
			return;
		}
		beating.n += 1;
		const n = beating.n;
		await this.call(
			"beat",
			() => {
				const held = this.room.claim;
				if (held?.holderId === this.id) {
					this.room.writeClaim({
						...held,
						beat: { run: beating.run, pick: beating.pick, n },
					});
				}
			},
			undefined,
			beating.run,
		);
	}

	// The next call of this kind gets this fault.
	next(kind: CallKind, fault: Fault) {
		this.oneShot.set(kind, fault);
	}

	freeze() {
		this.frozen = true;
	}

	unfreeze() {
		this.frozen = false;
		const thaw = this.thaw;
		this.thaw = [];
		for (const resume of thaw) {
			resume();
		}
		this.hear();
	}

	// The app closed and opened again (iOS reloading the page on the way back
	// from the background): the run that was going dies where it stood - its
	// step never lands, nothing it hadn't saved survives - and a new run
	// starts from the phone's save, with its own step-turn loop.
	reopen() {
		if (this.run !== undefined) {
			this.goneRuns.add(this.run);
		}
		this.reopens += 1;
		this.run = `${this.id}-run-${this.reopens + 1}`;
		if (this.running) {
			// Its step never ran to the end.
			this.ran.pop();
		}
		this.running = false;
		this.frozen = false;
		this.thaw = [];
		this.epoch += 1;
		this.turns = new StepTurns();
		this.beating = undefined;
		// The step the dying run had just put up, still in its queue.
		const unsaved = this.publishedUnsaved;
		this.publishedUnsaved = undefined;
		if (unsaved && this.before1221) {
			// Published again by the next start, laid on top (12-21: day 21
			// of free agency twice).
			setTimeout(() => {
				this.room.publish(this, this.room.version, unsaved.step);
				this.applied = this.room.version;
			}, 500);
		}
		this.hear();
	}

	// A connection restart: every answer still on its way is lost.
	hardRestart() {
		this.epoch += 1;
	}

	// The listeners: the room's head, applied as it arrives (unless a step is
	// running here - its version is about to collide - or the phone is
	// restoring), and the claim document.
	hear() {
		if (this.frozen || this.offline) {
			return;
		}
		this.knownHead = Math.max(this.knownHead, this.room.version);
		if (!this.running && !this.restoring) {
			this.applied = Math.max(this.applied, this.knownHead);
		}
		this.claimSeen = this.room.claim ? { ...this.room.claim } : undefined;
		this.watch.see(this.claimSeen, Date.now());
	}

	private awake(): Promise<void> {
		return this.frozen
			? new Promise((resolve) => {
					this.thaw.push(resolve);
				})
			: Promise.resolve();
	}

	private hop() {
		const [low, high] = this.latency;
		return sleep(low + Math.floor(this.random() * (high - low)));
	}

	private async call<T>(
		kind: CallKind,
		effect: () => T,
		failed: T,
		// The run the call is made for (the page's beat names its own).
		forRun = this.run,
	): Promise<T> {
		const epoch = this.epoch;
		const run = forRun;
		await this.hop();
		await this.awake();
		if (run !== this.run) {
			// That run is dead.
			return never();
		}
		const fault = this.oneShot.get(kind) ?? this.fault(kind);
		this.oneShot.delete(kind);
		if (this.offline || fault === "hang") {
			return never();
		}
		if (fault === "fail") {
			await this.hop();
			return failed;
		}
		let result = effect();
		if (fault === "lost-reply-retry") {
			result = effect();
		}
		if (fault === "drop-reply") {
			return never();
		}
		await this.hop();
		await this.awake();
		if (epoch !== this.epoch) {
			return never();
		}
		return result;
	}

	private claimEffect(step: Step) {
		return () => {
			const held = this.room.claim;
			const now = Date.now();
			// The transaction's own read: the server's answer.
			this.watch.see(held, now, true);
			const goneRun =
				!this.noRunLocks &&
				held?.holderId === this.id &&
				held.holderRun !== undefined &&
				this.goneRuns.has(held.holderRun)
					? held.holderRun
					: undefined;
			const result = claimAdvance(this.room.claim, {
				draftKey: step.stageKey,
				pick: step.step,
				now: Date.now(),
				leaseMs: LEASE,
				holderId: this.id,
				holderRun: this.run,
				goneRun,
				quiet: this.before1221 ? undefined : this.watch.quietProof(held, now),
			});
			if ("refused" in result) {
				this.lastRejection = result.refused;
				return false;
			}
			this.room.writeClaim(
				this.before1221
					? (({ beat: _beat, ...doc }) => doc)(result.doc)
					: result.doc,
			);
			return true;
		};
	}

	private settleEffect(
		step: Step,
		mark: { completed: true; verified: true } | { released: true },
	) {
		return () => {
			const next = settleAdvanceClaim(
				this.room.claim,
				{
					draftKey: step.stageKey,
					pick: step.step,
					holderId: this.id,
					holderRun: this.run,
				},
				mark,
			);
			if (next) {
				this.room.writeClaim(next);
			}
		};
	}

	private async runStep(step: Step) {
		this.lastOutcome = "stalled";
		if (this.cannotRun) {
			await sleep(50);
			return;
		}
		const base = this.applied;
		const run = this.run;
		this.ran.push(keyOf(step));
		this.running = true;
		this.onRunStart?.(base);
		await sleep(this.runMs);
		await this.awake();
		if (run !== this.run) {
			// The app was reopened under it: this run is gone.
			return never<void>();
		}
		this.running = false;
		// Published with the step (the after-action hook).
		if (this.room.publish(this, base, step)) {
			if (this.closeOnPublish?.(base)) {
				// Up, and the app closes before the answer.
				this.publishedUnsaved = { step };
				this.reopen();
				return never<void>();
			}
			this.applied = base + 1;
			this.knownHead = Math.max(this.knownHead, this.applied);
			this.lastOutcome = "moved";
			return;
		}
		// Another version won the room: thrown away. Unsaved, it is dropped
		// and the league read back (v2/stepHold.ts); saved, the phone needs
		// repair.
		if (this.before1221) {
			this.discards += 1;
		} else {
			// Never saved, so it never happened here.
			this.reverts += 1;
			this.ran.pop();
			this.dropped.push(keyOf(step));
		}
		this.restoring = true;
		this.lastOutcome = "discarded";
		setTimeout(() => {
			this.applied = this.room.version;
			this.knownHead = this.room.version;
			this.restoring = false;
		}, 2_000);
	}

	private io(step: Step): StepTurnIO {
		return {
			ensureReady: () => this.call("ready", () => undefined, undefined),
			verifyConnection: () => this.call("verify", () => true, false),
			catchUp: async () => {
				const head = await this.call(
					"catchUp",
					() => this.room.version,
					undefined,
				);
				if (head === undefined) {
					return false;
				}
				this.knownHead = Math.max(this.knownHead, head);
				if (!this.restoring) {
					this.applied = Math.max(this.applied, head);
				}
				return !this.restoring && this.applied >= this.knownHead;
			},
			stillDue: async () => {
				const due = PLAN[this.applied];
				return due !== undefined && keyOf(due) === keyOf(step);
			},
			claim: () => this.call("claim", this.claimEffect(step), false),
			claimRejection: () => this.lastRejection,
			claimed: async () => {
				if (!this.before1221 && this.run !== undefined) {
					this.beating = { run: this.run, pick: step.step, n: 0 };
					// The first beat at once (stepBeat.ts).
					void this.beat();
				}
			},
			turnEnded: () => {
				this.beating = undefined;
			},
			run: () => this.runStep(step),
			outcome: async () => this.lastOutcome,
			complete: () =>
				this.call(
					"complete",
					this.settleEffect(step, { completed: true, verified: true }),
					undefined,
				),
			release: () =>
				this.call(
					"release",
					this.settleEffect(step, { released: true }),
					undefined,
				),
			log: (event, data) => {
				this.lines.push(`${Date.now()} ${event} ${JSON.stringify(data)}`);
			},
		};
	}

	// draftReady's evaluate pass, the part that decides whether to take a turn.
	async evaluate() {
		if (this.frozen || this.offline) {
			return;
		}
		const step = PLAN[this.applied];
		if (!step || this.turns.busy) {
			return;
		}
		const now = Date.now();
		// A claim that has looked still a while is read from the server
		// (draftReady readQuietClaim).
		if (
			!this.before1221 &&
			this.claimSeen?.holderId !== this.id &&
			this.watch.wantsFreshRead(this.claimSeen, now)
		) {
			void this.call(
				"read",
				() => {
					this.claimSeen = this.room.claim ? { ...this.room.claim } : undefined;
					this.watch.see(this.claimSeen, Date.now(), true);
				},
				undefined,
			);
		}
		const caughtUp = this.applied >= this.knownHead;
		const busyElsewhere =
			runningClaim(this.claimSeen, {
				clientId: this.id,
				now,
				leaseMs: LEASE,
				position:
					caughtUp && !this.restoring && !this.oldBusyRule
						? positionAt(this.applied)
						: undefined,
				quiet:
					!this.before1221 &&
					this.watch.quietProof(this.claimSeen, now) !== undefined,
			}) !== undefined;
		if (!caughtUp || this.restoring || busyElsewhere) {
			this.turns.notDue();
			return;
		}
		const result = await this.turns.take(
			step,
			{ hidden: this.hidden, now },
			this.io(step),
		);
		if (result !== "busy" && result !== "waiting") {
			setTimeout(() => {
				void this.evaluate();
			}, 500);
		}
	}
}

const makeRoom = (options: PhoneOptions[], seed = 1) => {
	const room = new Room();
	const random = makeSeededRandom(seed * 7919);
	room.devices = options.map((o, i) => new Phone(room, o, seed * 1000 + i + 1));
	for (const device of room.devices) {
		device.start(Math.floor(random() * EVALUATE_MS));
	}
	return { room, phones: room.devices };
};

// Run until every step is in the room, or `limitMs` passes. `each` runs every
// simulated second (scripted hides, freezes, restarts).
const play = async (
	room: Room,
	limitMs: number,
	each?: (elapsedMs: number) => void,
) => {
	let elapsed = 0;
	while (elapsed < limitMs && room.version < PLAN.length) {
		await vi.advanceTimersByTimeAsync(1_000);
		elapsed += 1_000;
		each?.(elapsed);
	}
	// Let the last turns settle.
	await vi.advanceTimersByTimeAsync(30_000);
	return elapsed;
};

const assertSafe = async (room: Room) => {
	// BENCH_DEBUG=<file>: the timeline and every phone's ready-up lines.
	const debugFile: string | undefined = (globalThis as any).process?.env
		?.BENCH_DEBUG;
	if (debugFile) {
		const { appendFileSync } = await import(("node" + ":fs") as any);
		appendFileSync(
			debugFile,
			[
				`=== ${expect.getState().currentTestName}`,
				`longest wait ${room.longestWait()}ms`,
				room.timeline(),
				...room.devices.map((d) => `--- ${d.id}\n${d.lines.join("\n")}`),
				"",
			].join("\n"),
		);
	}
	// Every step exactly once, in order.
	assert.deepStrictEqual(
		room.steps.map(keyOf),
		PLAN.map(keyOf),
		"the room has every step once, in order",
	);
	// No step ran on two phones.
	const ranBy = new Map<string, string[]>();
	for (const device of room.devices) {
		for (const key of device.ran) {
			ranBy.set(key, [...(ranBy.get(key) ?? []), device.id]);
		}
	}
	const twice = [...ranBy].filter(([, by]) => by.length > 1);
	assert.deepStrictEqual(twice, [], "no step ran on two phones");
	for (const device of room.devices) {
		assert.strictEqual(device.discards, 0, `${device.id} needed no repair`);
		if (!device.frozen) {
			assert.isFalse(device.turns.busy, `${device.id}'s loop is free`);
		}
	}
};

describe("ready-up room (multi-phone bench)", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});
	afterEach(() => {
		vi.clearAllTimers();
		vi.useRealTimers();
	});

	test("three phones, nothing goes wrong", async () => {
		const { room } = makeRoom([{ id: "A" }, { id: "B" }, { id: "C" }]);
		await play(room, 30 * 60_000);
		await assertSafe(room);
		assert.isBelow(room.longestWait(), 5_000);
	});

	describe("TONIGHT (12-14, 8 days left): the phone running the days drops a request in a connection restart", () => {
		// Dom's phone ran the days; Alex's was in the background.
		const tonight = () =>
			makeRoom([
				{ id: "dom", latency: [40, 120] },
				{ id: "alex", hidden: true },
			]);
		const eightLeft = PLAN.findIndex(
			(s) => s.stageKey === "2026-8" && s.step === 992,
		);

		const replay = async (inject: (dom: Phone) => void) => {
			const { room, phones } = tonight();
			const [dom] = phones as [Phone, Phone];
			let injected = false;
			room.onPublish = (by, index) => {
				if (by === dom && index === eightLeft) {
					injected = true;
					inject(dom);
				}
			};
			await play(room, 60 * 60_000);
			assert.isTrue(injected, "Dom's phone ran the day to 8 left");
			await assertSafe(room);
			// It was 12.5 minutes.
			assert.isBelow(room.longestWait(), 30_000);
		};

		test("its done mark for the day never lands", async () => {
			await replay((dom) => {
				dom.next("complete", "hang");
			});
		});

		test("its claim on the next day lands, but the answer never comes", async () => {
			await replay((dom) => {
				dom.next("claim", "drop-reply");
			});
		});

		test("its phone dies right after publishing the day, before the done mark", async () => {
			await replay((dom) => {
				dom.offline = true;
			});
		});

		test("CONTROL: with the old busy check, a dead phone's open claim holds the room for the lease", async () => {
			const { room, phones } = makeRoom([
				{ id: "dom", latency: [40, 120], before1221: true },
				{ id: "alex", hidden: true, oldBusyRule: true, before1221: true },
			]);
			const [dom] = phones as [Phone, Phone];
			room.onPublish = (by, index) => {
				if (by === dom && index === eightLeft) {
					dom.offline = true;
				}
			};
			await play(room, 60 * 60_000);
			assert.isAtLeast(room.longestWait(), LEASE - 5_000);
		});

		test("both, and the connection restarts on top", async () => {
			await replay((dom) => {
				dom.next("complete", "hang");
				dom.next("claim", "drop-reply");
				setTimeout(() => {
					dom.hardRestart();
				}, 300);
			});
		});
	});

	describe("claims whose replies are lost and retried by Firestore", () => {
		const lossy = (run?: null) =>
			makeRoom(
				["A", "B", "C"].map((id, i) => {
					const random = makeSeededRandom(31 + i);
					return {
						id,
						run,
						fault: (kind: CallKind) =>
							kind === "claim" && random() < 0.3
								? ("lost-reply-retry" as const)
								: undefined,
					};
				}),
			);

		test("the run that made the claim gets it back: no waiting out the lease", async () => {
			const { room } = lossy();
			await play(room, 30 * 60_000);
			await assertSafe(room);
			assert.isBelow(room.longestWait(), 5_000);
		});

		test("CONTROL: without run ids (the old rule) the same room waits out the lease", async () => {
			const { room } = lossy(null);
			await play(room, 30 * 60_000);
			assert.isAtLeast(room.longestWait(), LEASE - 5_000);
		});
	});

	// A phone frozen a few seconds into a step (iOS stops a page it put
	// away): its page stops beating, so the step is taken over once the beat
	// has been quiet HOLDER_QUIET_MS, and the copy it finishes on waking is
	// dropped unsaved.
	const frozenMidStep = (frozenMs: number, before1221 = false) => {
		const { room, phones } = makeRoom([
			{ id: "A", latency: [30, 80], runMs: 20_000, before1221 },
			{ id: "B", before1221 },
			{ id: "C", before1221 },
		]);
		const [a] = phones as [Phone, Phone, Phone];
		let froze: string | undefined;
		a.onRunStart = (index) => {
			if (froze === undefined && index >= 10) {
				froze = keyOf(PLAN[index]!);
				setTimeout(() => {
					a.freeze();
					setTimeout(() => {
						a.unfreeze();
					}, frozenMs);
				}, 5_000);
			}
		};
		return { room, a, frozeOn: () => froze };
	};

	test("the phone running a step is frozen for two minutes: handed over in about a minute and a half, its copy dropped", async () => {
		const { room, a, frozeOn } = frozenMidStep(2 * 60_000);
		await play(room, 60 * 60_000);
		const key = frozeOn();
		assert.isDefined(key);
		await assertSafe(room);
		assert.deepStrictEqual(a.dropped, [key]);
		assert.strictEqual(a.reverts, 1);
		// 5 s into the step, then 75 s of quiet and a fresh read.
		assert.isBelow(room.longestWait(), 2 * 60_000);
	});

	test("REGRESSION (step 2's gap): frozen past the lease, the step is handed over in about a minute and a half and the late copy is dropped, not repaired", async () => {
		const { room, a, frozeOn } = frozenMidStep(LEASE + 60_000);
		await play(room, 60 * 60_000);
		assert.isDefined(frozeOn());
		// The room is long done; wait for A to wake.
		await vi.advanceTimersByTimeAsync(LEASE + 2 * 60_000);
		await assertSafe(room);
		assert.strictEqual(a.reverts, 1);
		assert.strictEqual(a.discards, 0);
		assert.isBelow(room.longestWait(), 2 * 60_000);
	});

	test("CONTROL: before 12-21 the same freeze holds the room for the lease and the late phone needs repair", async () => {
		const { room, a, frozeOn } = frozenMidStep(LEASE + 60_000, true);
		await play(room, 60 * 60_000);
		assert.isDefined(frozeOn());
		assert.deepStrictEqual(room.steps.map(keyOf), PLAN.map(keyOf));
		assert.strictEqual(a.discards, 1);
		assert.isAtLeast(room.longestWait(), LEASE);
	});

	test("a slow step on a phone whose page is awake (Smart CPU blocking the worker 90 s) is never taken over", async () => {
		const { room, phones } = makeRoom([
			{ id: "A", latency: [30, 80], runMs: 90_000 },
			{ id: "B", runMs: 90_000 },
			{ id: "C", runMs: 90_000 },
		]);
		await play(room, 4 * 60 * 60_000);
		await assertSafe(room);
		for (const phone of phones) {
			assert.strictEqual(phone.reverts, 0, `${phone.id} lost no step`);
		}
		assert.isBelow(room.longestWait(), 90_000 + 10_000);
	});

	test("a phone put away for good in the middle of a day: handed over in about a minute and a half", async () => {
		const { room, phones } = makeRoom([
			{ id: "dom", latency: [30, 80], runMs: 30_000 },
			{ id: "alex", latency: [40, 120], runMs: 30_000 },
		]);
		const [dom] = phones as [Phone, Phone];
		let putAway = false;
		dom.onRunStart = (index) => {
			if (!putAway && index >= 10) {
				putAway = true;
				setTimeout(() => {
					dom.hidden = true;
					dom.freeze();
				}, 10_000);
			}
		};
		await play(room, 60 * 60_000);
		assert.isTrue(putAway);
		assert.deepStrictEqual(room.steps.map(keyOf), PLAN.map(keyOf));
		assert.strictEqual(dom.discards, 0);
		// 10 s into the day, 75 s of quiet and a fresh read, then the day
		// (30 s) again on Alex's.
		assert.isBelow(room.longestWait(), 2 * 60_000 + 30_000);
		// Back on the phone: the day it never finished is dropped, not kept.
		dom.unfreeze();
		await vi.advanceTimersByTimeAsync(60_000);
		await assertSafe(room);
		assert.strictEqual(dom.reverts, 1);
	});

	describe("TODAY (12-21, 16:11): Alex's page reloads just as his day goes up", () => {
		const refresh = (before1221 = false) => {
			const { room, phones } = makeRoom([
				{ id: "alex", latency: [40, 120], before1221 },
				{ id: "dom", latency: [30, 80], before1221 },
			]);
			const [alex] = phones as [Phone, Phone];
			let closed = false;
			alex.closeOnPublish = (index) => {
				if (!closed && index >= 10) {
					closed = true;
					return true;
				}
				return false;
			};
			return { room, closed: () => closed };
		};

		test("REGRESSION: the day goes up once, and the reloaded app picks it up from the room", async () => {
			const { room, closed } = refresh();
			await play(room, 60 * 60_000);
			assert.isTrue(closed());
			await assertSafe(room);
			assert.isBelow(room.longestWait(), 10_000);
		});

		test("CONTROL: before 12-21 the reloaded app puts the same day up again", async () => {
			const { room, closed } = refresh(true);
			await play(room, 60 * 60_000);
			assert.isTrue(closed());
			assert.notDeepEqual(room.steps.map(keyOf), PLAN.map(keyOf));
			const counts = new Map<string, number>();
			for (const key of room.steps.map(keyOf)) {
				counts.set(key, (counts.get(key) ?? 0) + 1);
			}
			assert.isTrue(
				[...counts.values()].some((n) => n > 1),
				"a day twice",
			);
		});
	});

	describe("TODAY (12-21, 21 days left): Dom's phone is slow on a day, he leaves the app and opens it again", () => {
		const today = (dom: Partial<PhoneOptions> = {}) => {
			const { room, phones } = makeRoom([
				{ latency: [30, 80], runMs: 20_000, ...dom, id: "dom" },
				{ id: "alex", latency: [40, 120] },
			]);
			const [phone] = phones as [Phone, Phone];
			let reopened = false;
			phone.onRunStart = (index) => {
				if (!reopened && index >= 10) {
					reopened = true;
					// Ten seconds into the day he gives up on it and reopens the app.
					setTimeout(() => {
						phone.reopen();
					}, 10_000);
				}
			};
			return { room, dom: phone, reopenedYet: () => reopened };
		};

		test("REGRESSION: the reopened app takes the day straight back - no ten-minute wait", async () => {
			const { room, dom, reopenedYet } = today();
			await play(room, 60 * 60_000);
			assert.isTrue(reopenedYet());
			await assertSafe(room);
			// The day: ten seconds before the reopen, then run again from the
			// start (20 s) on the new run.
			assert.isBelow(room.longestWait(), 60_000);
			assert.strictEqual(dom.discards, 0);
		});

		test("a phone that can't tell its old run is gone still gets the day back once the old run's beat goes quiet", async () => {
			const { room, reopenedYet } = today({ noRunLocks: true });
			await play(room, 60 * 60_000);
			assert.isTrue(reopenedYet());
			await assertSafe(room);
			assert.isBelow(room.longestWait(), 2 * 60_000);
		});

		test("CONTROL: before 12-21, a phone that can't tell its old run is gone waits out the lease", async () => {
			const { room, reopenedYet } = today({
				noRunLocks: true,
				before1221: true,
			});
			await play(room, 60 * 60_000);
			assert.isTrue(reopenedYet());
			await assertSafe(room);
			assert.isAtLeast(room.longestWait(), LEASE - 30_000);
		});
	});

	test("a phone that wins steps but can't run them hands them back at once", async () => {
		const { room, phones } = makeRoom([
			{ id: "A", latency: [10, 30], cannotRun: true },
			{ id: "B" },
			{ id: "C" },
		]);
		const [a] = phones as [Phone, Phone, Phone];
		await play(room, 30 * 60_000);
		await assertSafe(room);
		assert.isTrue(
			a.lines.some((l) => l.includes("phaseReady:advance-stalled")),
			"it did win some",
		);
		assert.isBelow(room.longestWait(), 10_000);
	});

	test("a hidden phone lets the open one take the steps, and takes over when that one leaves", async () => {
		const { room, phones } = makeRoom([
			{ id: "hidden", hidden: true, latency: [10, 30] },
			{ id: "open" },
		]);
		const [hidden, open] = phones as [Phone, Phone];
		room.onPublish = (by, index) => {
			if (index === 20) {
				open.offline = true;
			}
		};
		await play(room, 60 * 60_000);
		await assertSafe(room);
		assert.isTrue(
			hidden.ran.every((key) => PLAN.findIndex((s) => keyOf(s) === key) > 20),
			"the open phone ran everything while it was there",
		);
		assert.isAbove(hidden.ran.length, 0);
	});

	describe("chaos: lost and hung requests, restarts, hidden and briefly frozen phones", () => {
		for (const seed of [1, 2, 3, 4, 5, 6, 7, 8]) {
			test(`seed ${seed}`, async () => {
				const chaos = makeSeededRandom(seed * 104_729);
				const { room, phones } = makeRoom(
					["A", "B", "C"].map((id) => ({
						id,
						runMs: 500 + Math.floor(chaos() * 3_000),
						fault: (kind: CallKind): Fault | undefined => {
							const r = chaos();
							if (r < 0.03) {
								return "drop-reply";
							}
							if (r < 0.06) {
								return "hang";
							}
							if (r < 0.11) {
								return "fail";
							}
							if (kind === "claim" && r < 0.21) {
								return "lost-reply-retry";
							}
							return undefined;
						},
					})),
					seed,
				);
				await play(room, 4 * 60 * 60_000, () => {
					for (const phone of phones) {
						const r = chaos();
						if (r < 0.01) {
							phone.hidden = !phone.hidden;
						} else if (r < 0.015) {
							phone.hardRestart();
						} else if (r < 0.018 && !phone.frozen) {
							phone.freeze();
							setTimeout(
								() => {
									phone.unfreeze();
								},
								5_000 + Math.floor(chaos() * 55_000),
							);
						}
					}
				});
				for (const phone of phones) {
					if (phone.frozen) {
						phone.unfreeze();
					}
				}
				await vi.advanceTimersByTimeAsync(60_000);
				await assertSafe(room);
				// A frozen holder is waited for (up to a minute here), and a
				// request that never answers costs its time limit.
				assert.isBelow(room.longestWait(), 2 * 60_000);
			});
		}
	});
});
