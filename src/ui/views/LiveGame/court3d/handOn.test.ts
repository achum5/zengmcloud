import { assert, describe, test } from "vitest";
import { CannotHandOn, handOnOf, keyHash, takenUp } from "./handOn.ts";

// (Written out and read back, as a builder with none of its own takes up
// the director handed on - see director.ts's HANDED ON.)
const again = (
	root: object,
	outside: unknown[] = [],
	readerOutside: unknown[] = outside,
	skip: ReadonlySet<string> = new Set(),
) => takenUp(handOnOf(root, skip, outside), readerOutside);

describe("3D: a director handed on", () => {
	test("numbers to the bit, words, and nothing lost", () => {
		const root = {
			a: 1.5,
			b: -0,
			c: Number.NaN,
			d: Infinity,
			e: -Infinity,
			f: 2 ** -1074,
			g: "a word",
			h: "",
			i: true,
			j: false,
			k: null,
			l: undefined,
			m: 0.1 + 0.2,
		};
		const back = again(root);
		assert.deepEqual(Object.keys(back), Object.keys(root));
		for (const k of Object.keys(root)) {
			assert.isTrue(
				Object.is(back[k], (root as Record<string, unknown>)[k]),
				k,
			);
		}
	});

	test("lists with their holes, maps and sets in their own order, blocks of numbers", () => {
		// eslint-disable-next-line no-sparse-arrays
		const holey = [1, , 3, ,];
		const map = new Map<unknown, unknown>([
			["z", 1],
			[2, "two"],
			["a", [1, 2]],
		]);
		const set = new Set<unknown>([3, "x", 1]);
		const f64 = new Float64Array([1.25, -0, Number.NaN]);
		const u8 = new Uint8Array([1, 2, 255]);
		const back = again({ holey, map, set, f64, u8, bare: Object.create(null) });
		const h = back.holey as unknown[];
		assert.strictEqual(h.length, 4);
		assert.deepEqual(
			[0, 1, 2, 3].map((k) => k in h),
			[true, false, true, false],
		);
		assert.deepEqual(
			[...(back.map as Map<unknown, unknown>).keys()],
			["z", 2, "a"],
		);
		assert.deepEqual((back.map as Map<unknown, unknown>).get("a"), [1, 2]);
		assert.deepEqual([...(back.set as Set<unknown>)], [3, "x", 1]);
		const g = back.f64 as Float64Array;
		assert.instanceOf(g, Float64Array);
		assert.isTrue(Object.is(g[1], -0) && Number.isNaN(g[2]));
		assert.deepEqual([...(back.u8 as Uint8Array)], [1, 2, 255]);
		assert.isNull(Object.getPrototypeOf(back.bare));
	});

	test("what is held from two places is the one thing read back, rings and all", () => {
		const run: Record<string, unknown> = { t0: 1, t1: 2 };
		const ring: Record<string, unknown> = { name: "ring" };
		ring.self = ring;
		const root = {
			moves: [run, run],
			byRun: new Map([[run, "his"]]),
			seen: new Set([run]),
			ring,
		};
		const back = again(root);
		const moves = back.moves as object[];
		assert.strictEqual(moves[0], moves[1]);
		const byRun = back.byRun as Map<object, string>;
		assert.strictEqual(byRun.get(moves[0]!), "his");
		assert.isTrue((back.seen as Set<object>).has(moves[0]!));
		const r = back.ring as Record<string, unknown>;
		assert.strictEqual(r.self, r);
	});

	test("what is not his own read back as the reader's own; a weak set as what it held", () => {
		const players = [
			{ pid: 1, ratings: { hgt: 50 } },
			{ pid: 2, ratings: { hgt: 60 } },
		];
		const events = [{ type: "jumpBall", t: 0 }];
		const directed = new WeakSet<object>();
		const a = { to: 1 };
		const b = { to: 2 };
		directed.add(b);
		const root = {
			rated: new Map(players.map((p) => [p.pid, p.ratings])),
			last: events[0],
			runs: [a, b],
			directed,
			// (Not written: skipped, and functions.)
			events,
			rng: () => 0.5,
		};
		const readers = structuredClone([events, players] as const);
		const back = takenUp(
			handOnOf(root, new Set(["events"]), [events, players]),
			readers,
		);
		assert.notProperty(back, "events");
		assert.notProperty(back, "rng");
		const rated = back.rated as Map<number, object>;
		assert.strictEqual(rated.get(2), readers[1][1]!.ratings);
		assert.strictEqual(back.last, readers[0][0]);
		const runs = back.runs as object[];
		const ws = back.directed as WeakSet<object>;
		assert.isFalse(ws.has(runs[0]!));
		assert.isTrue(ws.has(runs[1]!));
	});

	test("what can't be written says so", () => {
		assert.throws(
			() => handOnOf({ f: { g: () => 1 } }, new Set(), []),
			CannotHandOn,
		);
		assert.throws(
			() => handOnOf({ w: new WeakMap() }, new Set(), []),
			CannotHandOn,
		);
		class Own {
			x = 1;
		}
		assert.throws(
			() => handOnOf({ o: new Own() }, new Set(), []),
			CannotHandOn,
		);
		// (Read back from other things than it was made from.)
		const ratings = { hgt: 1 };
		const buf = handOnOf({ r: ratings }, new Set(), [[ratings]]);
		assert.throws(() => takenUp(buf, []), CannotHandOn);
	});

	test("a key, short, the same each time", () => {
		assert.strictEqual(keyHash("abc"), keyHash("abc"));
		assert.notStrictEqual(keyHash("abc"), keyHash("abd"));
	});
});
