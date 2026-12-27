import { assert, describe, test } from "vitest";
import { armsFor, type Catch, catchOf, handsAt, type Pass } from "./catch.ts";

const pass = (p: Partial<Pass> = {}): Pass => ({
	thrown: 0,
	caught: 500,
	comes: "straight",
	side: 1,
	far: 18,
	on: 0,
	across: 0,
	from: 0,
	next: "hold",
	within: Infinity,
	luck: [0, 0, 0],
	...p,
});
const brought = (c: Catch) => c.brought - c.caught;

describe("a pass taken", () => {
	test("where it comes to him: over the top up over his head, off the floor at his waist", () => {
		const high = catchOf(pass({ comes: "high" }));
		const straight = catchOf(pass());
		const low = catchOf(pass({ comes: "low" }));
		assert.isAbove(high.meet.u, straight.meet.u + 0.8);
		assert.isBelow(low.meet.u, straight.meet.u - 0.8);
		assert.isAbove(catchOf(pass({ comes: "side", side: 1 })).meet.s, 0.8);
		assert.isBelow(catchOf(pass({ comes: "side", side: -1 })).meet.s, -0.8);
	});

	test("the higher he takes it, the longer he is bringing it down", () => {
		const high = brought(catchOf(pass({ comes: "high" })));
		const straight = brought(catchOf(pass()));
		assert.isAbove(high, straight + 60);
		assert.isBelow(high, 500);
		assert.isAbove(straight, 150);
	});

	test("on to what is next as his hands are wanted for it, never let go of in a frame", () => {
		for (const within of [80, 160, 300]) {
			const c = catchOf(pass({ comes: "high", next: "dribble", within }));
			assert.isAtMost(c.done, c.caught + within + 150);
			assert.isBelow(handsAt(c, c.caught + within + 10)?.w ?? 0, 1);
			assert.isNull(handsAt(c, c.done));
			let was = 1;
			for (let t = c.caught; t < c.done; t += 1000 / 60) {
				const { w } = handsAt(c, t)!;
				assert.isBelow(was - w, 0.25);
				was = w;
			}
		}
	});

	test("on the run his arms are his stride's till it gets near", () => {
		const stood = catchOf(pass({ caught: 1000 }));
		const running = catchOf(pass({ caught: 1000, on: 15 }));
		assert.isBelow(stood.up, 550);
		assert.isAbove(running.up, stood.up + 100);
	});

	test("stood waiting, his hands come up to it as it comes, not held out for it", () => {
		const c = catchOf(pass({ caught: 1000 }));
		const at = (t: number) => {
			const h = handsAt(c, t)!;
			// (How far up they are, by how much of his arms it is.)
			return { w: h?.w ?? 0, u: h?.u ?? c.wait.u };
		};
		// (Film: a fifth of the way up 363 ms before, four fifths 132 before.)
		assert.isBelow(at(500).w, 0.1);
		assert.isAbove(at(780).w, 0.9);
		assert.isBelow(at(700).u, c.meet.u - 0.5);
		assert.isAbove(at(940).u, c.meet.u - 0.3);
	});

	test("his hands never jump: there as it comes, none further in a frame than hands go", () => {
		for (const comes of ["straight", "high", "low", "side"] as const) {
			for (const luck of [-1.5, 0, 1.5]) {
				const c = catchOf(pass({ comes, luck: [luck, luck, -luck] }));
				const at = handsAt(c, c.caught)!;
				assert.closeTo(at.w, 1, 1e-9);
				assert.closeTo(at.u, c.meet.u, 1e-9);
				let was = handsAt(c, c.up + 1)!;
				for (let t = c.up + 1; t < c.done; t += 5) {
					const h = handsAt(c, t)!;
					const far = Math.hypot(h.f - was.f, h.s - was.s, h.u - was.u);
					assert.isBelow(far / 0.005, 26, `${comes} ${luck} at ${t}`);
					was = h;
				}
			}
		}
	});

	test("his arms bend as arms do", () => {
		for (const u of [-2, -1, 0, 1, 2]) {
			for (const s of [-1.2, 0, 1.2]) {
				const a = armsFor({ f: 1.4, s, u, w: 1, open: 0 });
				assert.isAtLeast(a.el, 0);
				assert.isBelow(a.el, 150);
				assert.isBelow(Math.abs(a.twist), 60);
			}
		}
	});
});
