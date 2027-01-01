import { assert, test } from "vitest";
import type { BallSeg } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { knockedOff, type OffHim } from "./knockedOff.ts";
import { compile } from "./testGame.ts";

// A ball sent to a spot 4 ft off the man it is to go off, and on out.
const sent = (offOf: (pid: number) => OffHim, back = 0) => {
	const { tl } = compile("s8", 3);
	const t = tl.beats[1]!.actionStart;
	const [pid, tr] = [...tl.tracks].find(
		([p, x]) => p >= 0 && floorSpotOf(x, t) !== undefined,
	)!;
	const P = floorSpotOf(tr, t)!;
	const at = { x: P.x + 4, y: P.y, z: 1.4 };
	const fly: BallSeg = {
		kind: "fly",
		t0: t - 100,
		t1: t,
		from: back > 0 ? { x: P.x - back, y: P.y, z: 3 } : { pid },
		to: at,
		off: offOf(pid),
	};
	const bounce: BallSeg = {
		kind: "bounce",
		t0: t,
		t1: t + 1200,
		from: at,
		to: { x: P.x, y: -2 },
		hops: 2,
		h0: 1,
	};
	tl.ball = [
		...tl.ball.filter((s) => s.t0 < t - 100),
		fly,
		bounce,
		...tl.ball.filter((s) => s.t0 > t + 1200),
	];
	knockedOff(tl);
	const i = tl.ball.findIndex((s) => s.t0 === t - 100 && s.kind === "fly");
	const [a, b] = [tl.ball[i], tl.ball[i + 1]];
	assert(a?.kind === "fly" && !("pid" in a.to) && b?.kind === "bounce");
	return { P, to: a.to, a, b, bounce };
};

test("knocked loose off his leg, it turns at him - and goes out where it did", () => {
	const { P, to, a, b, bounce } = sent((pid) => ({ pid, on: 0.9 }));
	assert.approximately(Math.hypot(to.x - P.x, to.y - P.y), 0.9, 1e-6);
	assert.deepStrictEqual({ x: b.from.x, y: b.from.y }, { x: to.x, y: to.y });
	assert.deepStrictEqual(b.to, bounce.to);
	assert.strictEqual(b.t1, bounce.t1);
	assert.isFalse("off" in a);
});

test("knocked loose off his hand, it turns out in front of him", () => {
	const { P, to } = sent((pid) => ({
		pid,
		hand: { f: 2, s: 0.5 },
	}));
	assert.approximately(Math.hypot(to.x - P.x, to.y - P.y), 2.06, 0.01);
});

test("off a man farther away, it takes as long as it takes to get to him", () => {
	const { to, P, a, b, bounce } = sent((pid) => ({ pid, on: 0.9 }), 9);
	const far = Math.hypot(to.x - (P.x - 9), to.y - P.y);
	assert.isAbove(far, 6);
	assert.isBelow((far * 1000) / (a.t1 - a.t0), 32);
	assert.strictEqual(b.t0, a.t1);
	assert.strictEqual(b.t1, bounce.t1);
});
