import { assert, describe, test } from "vitest";
import { type Loose, takeOf, takesAt } from "./takes.ts";

const board = (over: Partial<Loose> = {}): Loose => ({
	from: "air",
	caught: 1000,
	landed: 1300,
	peak: 2,
	meet: { f: 0.6, s: 0, u: 1.7 },
	one: false,
	waits: 0,
	crowd: 0,
	side: 1,
	big: 0.5,
	dead: false,
	next: "pass",
	within: 1200,
	goes: 1500,
	ends: 650,
	own: 0.5,
	draw: [0.5, 0.5, 0.9],
	...over,
});

describe("how he takes a loose ball", () => {
	test("a man off on his dribble has it down lower than one looking up", () => {
		const off = takeOf(board({ next: "dribble" }));
		const looks = takeOf(board());
		assert(off.home.u < looks.home.u - 0.3);
		assert(off.brought < looks.brought);
	});

	test("in a crowd he keeps it in at his chin, elbows out, and quicker", () => {
		const alone = takeOf(board());
		const crowded = takeOf(board({ crowd: 1 }));
		assert(crowded.flare > 40);
		assert.strictEqual(alone.flare, 0);
		assert(crowded.home.u > alone.home.u);
		assert(crowded.home.f < alone.home.f);
		assert(crowded.brought < alone.brought);
	});

	test("some hold it up over their heads till it goes, big men most", () => {
		const share = (over: Partial<Loose>): number => {
			let n = 0;
			for (let i = 0; i < 100; i++) {
				const c = (i + 0.5) / 100;
				n +=
					takeOf(board({ ...over, draw: [0.5, 0.5, c] })).home.u > 0.3 ? 1 : 0;
			}
			return n;
		};
		assert(share({ crowd: 1, big: 1 }) > share({ crowd: 0, big: 1 }) + 20);
		assert(share({ crowd: 1, big: 1 }) > share({ crowd: 1, big: 0 }) + 10);
		assert.strictEqual(share({ dead: true, crowd: 1, big: 1 }), 0);
	});

	test("done with inside what evaluate.ts looks back for", () => {
		for (const a of [0, 1]) {
			const k = takeOf(
				board({
					crowd: 1,
					big: 1,
					within: Infinity,
					goes: Infinity,
					draw: [a, 0.5, 0],
				}),
			);
			assert(k.done - k.caught < 1600);
		}
	});

	test("away from the man on him, in his hands - in one hand, in front", () => {
		assert(takeOf(board({ next: "dribble", crowd: 1, side: 1 })).home.s < 0);
		assert(takeOf(board({ next: "dribble", crowd: 1, side: -1 })).home.s > 0);
		assert(
			takeOf(board({ next: "dribble", crowd: 1, one: true })).home.s === 0,
		);
	});

	test("his hands are there for what he does next", () => {
		for (const within of [150, 300, 500]) {
			const k = takeOf(board({ next: "shot", within, goes: within + 300 }));
			assert(k.brought <= k.caught + within);
			assert(k.done <= k.caught + within + 200);
			assert.isNull(takesAt(k, k.caught + within + 300));
		}
	});

	test("nothing jumps: his arms come and go by degrees", () => {
		for (const from of ["air", "hop", "floor"] as const) {
			for (const waits of [0, 500, 900]) {
				const k = takeOf(board({ from, waits, crowd: 0.7 }));
				let w = 0;
				let knee = 0;
				for (let t = 0; t < 3000; t += 8) {
					const a = takesAt(k, t);
					assert(Math.abs((a?.w ?? 0) - w) < 0.16, `${from} ${t}`);
					const bends = (a?.knee ?? 0) * (a?.w ?? 0);
					assert(Math.abs(bends - knee) < 3.5, `${from} ${t} ${bends}`);
					w = a?.w ?? 0;
					knee = bends;
				}
			}
		}
	});

	test("under it for a while, his hands are up for it before it is there", () => {
		const k = takeOf(board({ waits: 900 }));
		assert(k.up < k.caught - 400);
		assert(takesAt(k, k.caught - 200)!.w > 0.9);
		const runs = takeOf(board({ waits: 0 }));
		assert.isNull(takesAt(runs, runs.caught - 100));
	});
});
