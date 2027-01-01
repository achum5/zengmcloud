import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { fakeGame, inParts } from "./testGame.ts";
import type * as Director from "./director.ts";
import type { StageInput } from "./director.ts";
import { partsOf } from "./parts.ts";

// A stand-in for the court's worker as a phone has it: lays a part out, or
// plays out what another laid out, or does all of it (see stager.ts's HALVES).
type Msg = {
	id?: number;
	input?: StageInput;
	share?: true;
	laid?: { of: number };
	fit?: unknown;
	rehearse?: unknown;
};
class Builder {
	static all: Builder[] = [];
	static most = 0;
	static stage: (input: StageInput) => {
		tl: any;
		early: unknown;
		after: unknown;
	};
	static laid = new Map<number, ReturnType<typeof Builder.stage>>();
	static of = 0;
	// (What comes after a part, its strides, held till then.)
	static stridesFrom: Promise<void> | undefined;
	onmessage?: (event: { data: unknown }) => void;
	onerror?: unknown;
	did: string[] = [];
	rehearsed?: Msg;
	down = false;
	constructor() {
		Builder.all.push(this);
		Builder.most = Math.max(
			Builder.most,
			Builder.all.filter((one) => !one.down).length,
		);
		setTimeout(() => this.say({ ready: true }), 0);
	}
	say(data: unknown) {
		if (!this.down) {
			this.onmessage?.({ data });
		}
	}
	postMessage(msg: Msg) {
		if ("fit" in msg) {
			setTimeout(() => this.say({ fit: true }), 0);
			return;
		}
		if ("rehearse" in msg) {
			this.rehearsed ??= msg;
			return;
		}
		const { id, input, laid } = msg;
		if (id === undefined) {
			return;
		}
		setTimeout(() => {
			if (this.down) {
				return;
			}
			const send = ({ tl, after }: ReturnType<typeof Builder.stage>) => {
				this.say({ id, timeline: tl, later: true });
				const strides = () => this.say({ id, after });
				if (Builder.stridesFrom) {
					void Builder.stridesFrom.then(strides);
				} else {
					strides();
				}
			};
			if (laid) {
				this.did.push("played");
				send(Builder.laid.get(laid.of)!);
				return;
			}
			const done = Builder.stage(input!);
			if (done.early !== undefined) {
				this.say({ id, early: done.early });
			}
			if (msg.share) {
				this.did.push("laid");
				const of = Builder.of++;
				Builder.laid.set(of, done);
				this.say({ id, laid: { of } });
			} else {
				this.did.push("all");
				send(done);
			}
		}, 1);
	}
	terminate() {
		this.down = true;
	}
}

// HOW MANY BUILDERS A PHONE BUILDS A GAME WITH before its picture is up (see
// builderRoom.ts).
describe("3D: a phone's builders, no picture up yet", () => {
	let kept: Map<string, string>;
	let compileStaged: typeof Director.compileStaged;
	const page = async () => {
		vi.resetModules();
		const { tellHere } = await import("./here.ts");
		tellHere({ coarse: true, dpr: 3, build: "test" });
		const director = await import("./director.ts");
		compileStaged = director.compileStaged;
		const { setStagedEarly } = await import("./stagingTick.ts");
		const { startsOf } = await import("./starts.ts");
		Builder.stage = (input) => {
			let early: unknown;
			setStagedEarly((value) => {
				early = value;
			});
			try {
				const tl = compileStaged(input);
				return {
					tl: structuredClone(tl),
					early,
					after: input.unstrided ? undefined : startsOf(tl),
				};
			} finally {
				setStagedEarly(undefined);
			}
		};
		return {
			...(await import("./stageCourt.ts")),
			...(await import("./memory.ts")),
			...(await import("./builderRoom.ts")),
		};
	};
	beforeEach(() => {
		kept = new Map();
		Builder.all = [];
		Builder.most = 0;
		Builder.laid.clear();
		Builder.stridesFrom = undefined;
		vi.stubGlobal("Worker", Builder);
		vi.stubGlobal("localStorage", {
			getItem: (k: string) => kept.get(k) ?? null,
			setItem: (k: string, v: string) => kept.set(k, v),
			removeItem: (k: string) => kept.delete(k),
		});
	});
	afterEach(async () => {
		await new Promise((resolve) => setTimeout(resolve, 5));
		vi.unstubAllGlobals();
		vi.resetModules();
	});
	const { events, players } = fakeGame("phone-builders", 90);
	const input = {
		events,
		players,
		step: false,
		learned: false,
		possession: false,
		film: false,
	};
	const parts = partsOf(events);
	const kinds = () => Builder.all.map((one) => [...new Set(one.did)]);
	const build = async (
		{ stageFirst, stageCourt }: Awaited<ReturnType<typeof page>>,
		gid: number,
		along: (done: number) => void = () => {},
	) => {
		const told: number[] = [];
		const how = await stageFirst(
			{ ...input, gid },
			0,
			(done) => {
				told.push(done);
				along(done);
			},
			new AbortController().signal,
			undefined,
			true,
		);
		assert.strictEqual(how, "staged");
		assert.strictEqual(told.at(-1), 1);
		assert.isTrue(told.every((d, i) => i === 0 || d > told[i - 1]!));
		// (The very same game, however many built it.)
		const tl = await stageCourt({ ...input, gid });
		assert.isUndefined(tl.upTo);
		assert.deepEqual(tl.beats, inParts({ ...input, gid }).beats);
		return told;
	};

	test("room for two: one lays out, the other plays out", async () => {
		assert.isAbove(parts.length, 3);
		await build(await page(), 1);
		assert.strictEqual(Builder.most, 2);
		assert.deepEqual(kinds(), [["laid"], ["played"]]);
	}, 60_000);

	test("its picture begun meanwhile: there as its first part is in, the game itself once that part's strides are", async () => {
		const { stageFirst, stageCourt } = await page();
		let strides!: () => void;
		Builder.stridesFrom = new Promise((resolve) => {
			strides = resolve;
		});
		const mine = { ...input, gid: 7 };
		const first = (stridesAfter: boolean) =>
			stageFirst(
				mine,
				0,
				() => {},
				new AbortController().signal,
				() => 0,
				false,
				undefined,
				stridesAfter,
			);
		// (Waiting for them, as on the league's clock.)
		let both = false;
		const with1 = first(false).then((how) => {
			both = true;
			return how;
		});
		assert.strictEqual(await first(true), "staged");
		let got = false;
		const game = stageCourt(mine).then((tl) => {
			got = true;
			return tl;
		});
		await new Promise((resolve) => setTimeout(resolve, 20));
		assert.isFalse(got);
		assert.isFalse(both);
		// (The builder at them not put down for the court's own start.)
		assert.strictEqual(Builder.all.filter((one) => one.down).length, 0);
		strides();
		const tl = await game;
		assert.strictEqual(await with1, "staged");
		assert.strictEqual(tl.upTo, parts[0]!.to + 1);
		assert.isTrue(tl.keptSteps!.length > 0);
		assert.strictEqual(Builder.all.filter((one) => one.down).length, 0);
	}, 60_000);

	test("no room beside a picture: one at a time, a fresh one for each kind of the work", async () => {
		kept.set("court3dNoRoomBeside", String(Date.now()));
		const told = await build(await page(), 2);
		assert.strictEqual(Builder.most, 1);
		assert.isTrue(kinds().every((did) => did.length === 1));
		assert.deepEqual(kinds().slice(0, 2), [["laid"], ["played"]]);
		// (How far it is, told as each is laid out too: not at a stand till the
		// first of them is in.)
		assert.isAbove(told.length, parts.length);
	}, 60_000);

	test("short of memory with two at it: put down, one at a time for the rest - and for the next game, though it eases", async () => {
		const p = await page();
		let upThen: Builder[] = [];
		await build(p, 3, () => {
			if (upThen.length === 0) {
				upThen = Builder.all.filter((one) => !one.down);
				Builder.most = 0;
				p.tellMemoryShort(true);
				setTimeout(() => p.tellMemoryShort(false), 20);
			}
		});
		assert.strictEqual(upThen.length, 2);
		assert.isTrue(upThen.every((one) => one.down));
		assert.isAtMost(Builder.most, 1);
		assert.isFalse(p.twoBuildHere());
		await build(p, 4);
		assert.strictEqual(Builder.most, 1);
	}, 60_000);

	test("short of memory as two rehearse for it: one at a time, the second put down", async () => {
		const p = await page();
		p.gameComing()();
		assert.strictEqual(Builder.all.filter((one) => !one.down).length, 2);
		p.tellMemoryShort(true);
		p.tellMemoryShort(false);
		let upThen = 0;
		await build(p, 6, () => {
			upThen = Math.max(upThen, Builder.all.filter((one) => !one.down).length);
		});
		assert.strictEqual(upThen, 1);
	}, 60_000);

	test("a game on its way: one of them rehearses laying out, where there is no room for two", async () => {
		kept.set("court3dNoRoomTwo", String(Date.now()));
		const p = await page();
		p.gameComing()();
		assert.strictEqual(Builder.all.length, 1);
		assert.isTrue(Builder.all[0]!.rehearsed?.share);
		await build(p, 5);
		assert.strictEqual(Builder.most, 1);
		assert.deepEqual(kinds().slice(0, 2), [["laid"], ["played"]]);
	}, 60_000);
});
