import { assert, describe, test } from "vitest";
import {
	armsDrawn,
	evalBall,
	evalPlayer,
	holdOf,
	type PlayerState,
	poseOf,
	withBody,
} from "./evaluate.ts";
import { clearAsDrawn, handsKeptOff, handsOffBodies } from "./handsOff.ts";
import { armClear, heldClear, newSolid, solidInto } from "./ownBody.ts";
import {
	ANIMS,
	type AnimName,
	bodyOf,
	bowed,
	type Limb,
	poseAt,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";
import { compile } from "./testGame.ts";

// A MAN SOLID TO HIMSELF (see ownBody.ts): no arm of his in his own head or
// body, whatever he is doing, and no jerk of it for that.

const body = bodyOf();
const off = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
const moved = (a: Limb, b: Limb) =>
	Math.max(off(a.mid, b.mid), off(a.end, b.end));
const PHASES = Array.from({ length: 21 }, (_, i) => i / 20);
const SIDES = [
	["armR", -1],
	["armL", 1],
] as const;
const cleared = (sk: Skeleton, nod: number) => {
	const S = solidInto(newSolid(), body, sk, 0, bowed({ nod, neckOn: 0 }, sk));
	return SIDES.map(([k, side]) => {
		const l = armClear(S, sk[k], side);
		return { was: sk[k], now: l, again: armClear(S, l, side) };
	});
};

describe("an arm out of his own body", () => {
	test("whatever move it is, all of it and at once, each bone its own length", () => {
		let left = 0;
		let seen = 0;
		let far = 0;
		for (const anim of Object.keys(ANIMS) as AnimName[]) {
			for (const at of PHASES) {
				const q = poseAt(anim, at);
				for (const { was, now, again } of cleared(skeleton(body, q), q.nod)) {
					seen += 1;
					if (now === was) {
						continue;
					}
					far = Math.max(far, moved(was, now));
					left += moved(now, again) > 0.06 ? 1 : 0;
					assert.deepStrictEqual(now.root, was.root);
					assert.closeTo(off(now.root, now.mid), off(was.root, was.mid), 0.02);
					assert.closeTo(off(now.mid, now.end), off(was.mid, was.end), 0.02);
				}
			}
		}
		// (Out of him as good as done: put out again, it stays where it is.)
		assert.isBelow(left / seen, 0.004, "still in him");
		assert.isAbove(far, 0.3);
	});

	test("goes no quicker for it than the pose does", () => {
		// (A hand carried down past his ear, his cheek and his chest to his hip,
		// a hundredth of the way at a time.)
		const q = poseAt("easy", 0);
		const at = (k: number) => ({
			...q,
			shN: 165 - 150 * k,
			elN: 150 - 60 * k,
			abN: 4,
		});
		let before = cleared(skeleton(body, at(0)), 0)[0]!;
		for (let i = 1; i <= 300; i++) {
			const now = cleared(skeleton(body, at(i / 300)), 0)[0]!;
			const pose = moved(before.was, now.was);
			assert.isBelow(moved(before.now, now.now), 4 * pose + 0.02, `${i}`);
			before = now;
		}
	});
});

describe("in a game", () => {
	test("hardly ever any of his arm in himself, as he is drawn", () => {
		const { tl } = compile("hands", 24);
		const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
		const S = newSolid();
		// (An arm this far from out of him, feet.)
		const IN = 0.15;
		const inHim = (sk: Skeleton, bow: number): number => {
			solidInto(S, body, sk, 0, bow);
			return SIDES.filter(
				([k, side]) => moved(sk[k], armClear(S, sk[k], side)) > IN,
			).length;
		};
		let posed = 0;
		let drawn = 0;
		for (let t = 0; t < tl.end; t += 200) {
			if (tl.fast.some(([a, b]) => t >= a && t < b)) {
				continue;
			}
			const sts: PlayerState[] = pids
				.map((pid) => evalPlayer(tl, pid, t))
				.filter((st) => st.shown)
				.map((st) => withBody({ ...st, look: 0 }, body));
			const ball = evalBall(tl, t, () => body);
			handsOffBodies(sts, () => body, undefined, ball, { tl, t });
			for (const st of sts) {
				const q = poseOf(st);
				const held =
					st.holding || st.grip !== undefined ? holdOf(st, body, q) : undefined;
				const sk = armsDrawn(st, body, q, held);
				const bow = bowed(q, sk);
				posed += inHim(sk, bow);
				drawn += inHim(
					clearAsDrawn(handsKeptOff(sk, st), st, body, q, held?.ball),
					bow,
				);
			}
		}
		assert.isAbove(posed, 50);
		assert.isBelow(drawn / posed, 0.2, `${drawn} of ${posed}`);
	}, 120_000);
});

describe("the ball he holds, out of his own legs", () => {
	// (Stood well down in his stance, his thighs out in front of him.)
	const q = poseAt("guard", 0);
	const sk = skeleton(body, q);
	const S = solidInto(newSolid(), body, sk, 0, bowed(q, sk));
	const { root, mid } = sk.legR;
	const on = (k: number): V3 => ({
		f: root.f + (mid.f - root.f) * k,
		s: root.s + (mid.s - root.s) * k,
		u: root.u + (mid.u - root.u) * k,
	});
	const gone = (p: V3): V3 => {
		const by = heldClear(S, p, []);
		return by ? { f: p.f + by.f, s: p.s + by.s, u: p.u + by.u } : p;
	};

	test("held in the middle of his thigh, it comes out in front of it", () => {
		for (const k of [0.4, 0.6, 0.8]) {
			const was = on(k);
			const now = gone(was);
			assert.isAbove(now.f - was.f, 0.3);
			// (Out of it: from the nearest of the line down the middle of it.)
			const least = Math.min(...PHASES.map((x) => off(now, on(x))));
			assert.isAbove(least, 0.6);
			assert.isBelow(off(gone(now), now), 0.05);
		}
	});

	test("out in front of his legs, it stays where it is", () => {
		const at = { ...on(0.6), f: mid.f + 1 };
		assert.strictEqual(gone(at), at);
	});

	test("brought down past his thigh, it goes round it without a jump", () => {
		let was: V3 | undefined;
		let most = 0;
		for (let u = root.u + 1.2; u > mid.u - 0.6; u -= 0.01) {
			const now = gone({ f: on(0.8).f + 0.25, s: on(0.8).s, u });
			if (was) {
				most = Math.max(most, off(now, was));
			}
			was = now;
		}
		assert.isBelow(most, 0.08);
	});
});
