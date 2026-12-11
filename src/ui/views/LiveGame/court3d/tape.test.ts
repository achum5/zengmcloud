import { assert, beforeAll, describe, test } from "vitest";
import { compileStaged, type StageInput } from "./director.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { partsOf } from "./parts.ts";
import { withSpots } from "./shotSpots.ts";
import { startsOf } from "./starts.ts";
import { packTape, unpackTape } from "./tape.ts";
import { stagePart } from "../../../../court/server.ts";
import { pickShotSpots, withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";

// A TAPE READ BACK IS WHAT A BROWSER'S OWN COPY WOULD BE (see tape.ts): the
// same to the bit, the same shape, and one object in two places one object
// in two places again.

// Where `a` and `b` first part, or undefined: walked side by side, every
// number by its bits, every object's keys in order, Maps and Sets in order,
// and each object met before met again at the same places in both.
export const partsAt = (a: unknown, b: unknown): string | undefined => {
	const ab = new Map<object, object>();
	const ba = new Map<object, object>();
	const walk = (x: unknown, y: unknown, path: string): string | undefined => {
		if (typeof x !== typeof y) {
			return `${path}: ${typeof x} vs ${typeof y}`;
		}
		if (typeof x === "number") {
			return Object.is(x, y) ? undefined : `${path}: ${x} vs ${y}`;
		}
		if (typeof x !== "object" || x === null || y === null) {
			return x === y ? undefined : `${path}: ${String(x)} vs ${String(y)}`;
		}
		const yo = y as object;
		const was = ab.get(x);
		if (was !== undefined || ba.has(yo)) {
			return was === yo ? undefined : `${path}: shared apart`;
		}
		ab.set(x, yo);
		ba.set(yo, x);
		if (Object.getPrototypeOf(x) !== Object.getPrototypeOf(yo)) {
			return `${path}: kind`;
		}
		if (ArrayBuffer.isView(x)) {
			const p = x as unknown as Float64Array;
			const q = yo as unknown as Float64Array;
			if (p.length !== q.length) {
				return `${path}: length`;
			}
			for (let i = 0; i < p.length; i++) {
				if (!Object.is(p[i], q[i])) {
					return `${path}[${i}]`;
				}
			}
			return undefined;
		}
		if (Array.isArray(x)) {
			const q = yo as unknown[];
			if (x.length !== q.length) {
				return `${path}: length ${x.length} vs ${q.length}`;
			}
			for (let i = 0; i < x.length; i++) {
				if (i in x !== i in q) {
					return `${path}[${i}]: hole`;
				}
				const d = walk(x[i], q[i], `${path}[${i}]`);
				if (d) {
					return d;
				}
			}
			return undefined;
		}
		if (x instanceof Map || x instanceof Set) {
			const p = [...x.entries()];
			const q = [...(yo as Map<unknown, unknown>).entries()];
			if (p.length !== q.length) {
				return `${path}: size`;
			}
			for (let i = 0; i < p.length; i++) {
				const d =
					walk(p[i]![0], q[i]![0], `${path}<${i}>`) ??
					walk(p[i]![1], q[i]![1], `${path}<${i}>`);
				if (d) {
					return d;
				}
			}
			return undefined;
		}
		const pk = Object.keys(x);
		const qk = Object.keys(yo);
		if (pk.join() !== qk.join()) {
			return `${path}: keys ${pk.join()} vs ${qk.join()}`;
		}
		for (const k of pk) {
			const d = walk(
				(x as Record<string, unknown>)[k],
				(yo as Record<string, unknown>)[k],
				`${path}.${k}`,
			);
			if (d) {
				return d;
			}
		}
		return undefined;
	};
	return walk(a, b, "");
};

const back = (v: unknown) => unpackTape(packTape(v));

describe("tape.ts", () => {
	test("every kind of value read back the same, to the bit", () => {
		const shared = { x: 1, y: [2, 3] };
		const cycle: Record<string, unknown> = { name: "loop" };
		cycle.self = cycle;
		const sparse = [1, , 3]; // eslint-disable-line no-sparse-arrays
		const v = {
			nums: [
				0,
				-0,
				1,
				-1,
				127,
				128,
				-129,
				2 ** 30,
				2 ** 31 - 1,
				-(2 ** 31),
				2 ** 31,
				2 ** 53,
				-(2 ** 53) - 2,
				0.1,
				-1.5e-300,
				Number.NaN,
				Number.POSITIVE_INFINITY,
				Number.NEGATIVE_INFINITY,
				Number.MIN_VALUE,
				Number.MAX_VALUE,
			],
			strings: ["", "run", "run", "é ünï ✓ 🏀", "a\u0000b"],
			flags: [true, false, null, undefined],
			sparse,
			empty: { list: [], obj: {}, map: new Map(), set: new Set() },
			map: new Map<unknown, unknown>([
				[3, "three"],
				["k", shared],
				[shared, 4],
			]),
			set: new Set([1, "one", shared]),
			typed: {
				f64: new Float64Array([1.5, Number.NaN, -0]),
				f32: new Float32Array([0.25, -3]),
				i32: new Int32Array([-7, 8]),
				u8: new Uint8Array([1, 2, 3]),
				view: new Float64Array([9, 8, 7, 6]).subarray(1, 3),
			},
			shared,
			again: shared,
			cycle,
			"10": "number-like key",
			"2": "first",
		};
		const got = back(v);
		assert.strictEqual(partsAt(v, got), undefined);
		assert.strictEqual(partsAt(structuredClone(v), got), undefined);
		const g = got as typeof v;
		assert.strictEqual(g.shared, g.again);
		assert.strictEqual(g.cycle.self, g.cycle);
		assert.isFalse(1 in g.sparse);
		assert.strictEqual(g.typed.view.byteOffset, 0);
		assert.strictEqual(g.typed.view.buffer.byteLength, 16);
	});

	test("a tape read from a buffer it does not start, and not from a multiple of 8", () => {
		const t = packTape({ a: [1.25, 2], b: new Float64Array([3.5]) });
		const big = new Uint8Array(t.length + 3);
		big.set(t, 3);
		assert.strictEqual(
			partsAt(unpackTape(big.subarray(3)), {
				a: [1.25, 2],
				b: new Float64Array([3.5]),
			}),
			undefined,
		);
	});

	test("what a worker could not send either is refused, not changed", () => {
		assert.throws(() => packTape({ f: () => 1 }), /function/);
		assert.throws(() => packTape(new Date(0)), /Date/);
		assert.throws(() => packTape(new DataView(new ArrayBuffer(4))), /DataView/);
		assert.throws(() => unpackTape(new Uint8Array(40)), /not a tape/);
	});

	describe("a real game's first period", () => {
		const importNode = (name: string) => import(/* @vite-ignore */ name);
		let input: StageInput;
		// (The court worker's: the part's tape, then its strides'.)
		let here: { tl: Uint8Array; st: Uint8Array } | undefined;
		beforeAll(async () => {
			const { readFileSync } = await importNode("node:fs");
			const b = readFileSync("public/img/possessions/engine.bin");
			setNets(
				parseNets(b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength)),
			);
			const game = await simRealGame(11);
			const gid = 4242;
			const events = structuredClone(game.events);
			pickShotSpots(events, gid);
			input = {
				events: withShotsAt(events),
				players: game.players,
				gid,
				gender: "male",
				step: true,
				possession: true,
				floor: false,
				learned: true,
				moves: false,
			};
		});

		// As the court worker sends it: the part, then its strides (see
		// stager.ts's serveStaging) - each read back as the page's copy of it
		// would be.
		test("staged, then its strides, read back as the browser's copy", () => {
			const part = partsOf(input.events)[0]!;
			const tl = withSpots(compileStaged({ ...input, part, last: false }));
			const copy = structuredClone(tl);
			const tape = packTape(tl);
			assert.strictEqual(partsAt(copy, unpackTape(tape)), undefined);
			const starts = startsOf(tl);
			assert.strictEqual(
				partsAt(structuredClone(starts), back(starts)),
				undefined,
			);
			here = { tl: tape, st: packTape(starts) };
			// (What the staged game is made of: the sizes, for the record.)
			assert.isBelow(tape.length, 16e6);
		}, 240_000);

		test("the game it is staged from too", () => {
			assert.strictEqual(
				partsAt(structuredClone(input), back(input)),
				undefined,
			);
		});

		// The server stages it from the asker's tape of the game (see
		// src/court/server.ts): the very tapes the court worker's staging
		// makes.
		test("staged by the server: the court worker's, to the bit", async () => {
			assert.isDefined(here);
			const part = partsOf(input.events)[0]!;
			let tl: Uint8Array | undefined;
			const st = await stagePart(
				packTape(input),
				{ ...part, last: false },
				async (tape) => {
					tl = tape;
				},
			);
			assert.deepEqual(tl, here!.tl);
			assert.deepEqual(st, here!.st);
		}, 240_000);
	});
});
