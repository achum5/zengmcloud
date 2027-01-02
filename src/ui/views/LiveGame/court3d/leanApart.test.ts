import { assert, describe, test } from "vitest";
import {
	armsDrawn,
	bodyPoint,
	evalBall,
	evalPlayer,
	holdOf,
	type PlayerState,
	poseOf,
	withBody,
} from "./evaluate.ts";
import { clearAsDrawn, handsKeptOff, handsOffBodies } from "./handsOff.ts";
import {
	addApart,
	BALLS,
	ballsOf,
	leanApart,
	leansOf,
	startApart,
	type Two,
} from "./leanApart.ts";
import {
	bodyOf,
	type Limb,
	poseAt,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";
import { compile } from "./testGame.ts";

// TWO BODIES ARE NEVER IN THE SAME PLACE (see leanApart.ts), and no hand is
// bent back on its arm for being kept out of one (see poses.ts wristGives).

const body = bodyOf();
type Balls = Float64Array;
const balls = (sk: Skeleton, at: Parameters<typeof ballsOf>[4]): Balls =>
	ballsOf(new Float64Array(BALLS * 4), sk, body, 1, at);
// (So deep in each other, feet, the worst of it.)
const deep = (A: Balls, B: Balls): number => {
	let most = 0;
	for (let i = 0; i < A.length; i += 4) {
		for (let j = 0; j < B.length; j += 4) {
			most = Math.max(
				most,
				A[i + 3]! +
					B[j + 3]! -
					Math.hypot(
						A[i]! - B[j]!,
						A[i + 1]! - B[j + 1]!,
						A[i + 2]! - B[j + 2]!,
					),
			);
		}
	}
	return most;
};
const stood = (anim: "guard" | "ready", x: number, y: number, yaw: number) =>
	balls(skeleton(body, poseAt(anim, 0)), (p) =>
		bodyPoint({ x, y, z: 0, yaw }, p),
	);
// (Tipped that way over his feet, radians across the floor.)
const leant = (A: Balls, x: number, y: number): Balls => {
	const out = A.slice();
	for (let i = 0; i < out.length; i += 4) {
		out[i] = out[i]! + x * A[i + 2]!;
		out[i + 1] = out[i + 1]! + y * A[i + 2]!;
	}
	return out;
};

describe("two men who would be in each other", () => {
	test("lean off each other till they are not, and no further", () => {
		let met = 0;
		for (let i = 0; i < 200; i++) {
			const round = i * 0.7;
			const far = 1.1 + ((i * 7) % 12) / 10;
			const A = stood("guard", 0, 0, i * 1.3);
			const B = stood(
				i % 2 ? "guard" : "ready",
				far * Math.cos(round),
				far * Math.sin(round),
				i * 2.1,
			);
			startApart();
			addApart(A, B, 0.5, 0.5, 0, 0);
			const lean = leanApart();
			if (deep(A, B) <= 0.04) {
				assert.isUndefined(lean);
				continue;
			}
			met += 1;
			assert(lean);
			const now = (k: number) =>
				deep(
					leant(A, (-lean.x * k) / 2, (-lean.y * k) / 2),
					leant(B, (lean.x * k) / 2, (lean.y * k) / 2),
				);
			assert.isBelow(now(1), 0.05, `${i}`);
			assert.isAbove(now(0.8), 0.04, `${i}: further than it takes`);
		}
		assert.isAbove(met, 50);
	});

	test("between two others, he is not put off the one into the other", () => {
		let met = 0;
		for (let i = 0; i < 100; i++) {
			const men = [-1, 0, 1].map((k) =>
				stood("ready", k * 1.25, 0.2 * Math.sin(i * 1.7 + k), i * 1.3 + k * 2),
			);
			const pair = (a: number, b: number) => ({
				a,
				b,
				sa: 0.5,
				sb: 0.5,
				all: 1,
				each: (add: Parameters<Two["each"]>[0]) => {
					add(men[a]!, men[b]!, 0, 0);
				},
			});
			const before = Math.max(deep(men[0]!, men[1]!), deep(men[1]!, men[2]!));
			const leans = leansOf([pair(0, 1), pair(1, 2), pair(0, 2)]);
			if (before <= 0.04) {
				continue;
			}
			met += 1;
			assert(leans);
			const now = men.map((m, k) => leant(m, ...(leans.get(k) ?? [0, 0])));
			for (const [a, b] of [
				[0, 1],
				[1, 2],
			] as const) {
				assert.isBelow(deep(now[a]!, now[b]!), 0.08, `${i}: ${a} in ${b}`);
			}
		}
		assert.isAbove(met, 20);
	});
	test("going by each other, they lean aside, not back the way they came", () => {
		startApart();
		for (let k = -2; k <= 2; k++) {
			addApart(
				stood("ready", k * 0.5, 0, 0),
				stood("ready", -k * 0.5, 0.6, Math.PI),
				0.5,
				0.5,
				0,
				0,
			);
		}
		const lean = leanApart();
		assert(lean);
		assert.isAbove(lean.y, 0);
		assert.isBelow(Math.abs(lean.x), 0.55 * lean.y);
	});

	test("too deep in each other to be had clear, they lean all they can", () => {
		let all = 0;
		for (let i = 0; i < 40; i++) {
			startApart();
			for (let k = -2; k <= 2; k++) {
				addApart(
					stood("guard", k * 0.5, 0, 0),
					stood("guard", -k * 0.5, i / 400, Math.PI),
					0.5,
					0.5,
					0,
					0,
				);
			}
			const lean = leanApart();
			assert(lean);
			all = Math.max(all, Math.hypot(lean.x, lean.y));
		}
		assert.closeTo(all, 0.45, 1e-9);
	});
});

describe("in a game", () => {
	const { tl } = compile("hands", 24);
	const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
	const away = (a: V3, b: V3): V3 => {
		const f = b.f - a.f;
		const s = b.s - a.s;
		const u = b.u - a.u;
		const n = Math.hypot(f, s, u) || 1;
		return { f: f / n, s: s / n, u: u / n };
	};
	const bent = ({ mid, end, tip }: Limb): number => {
		if (!tip) {
			return 0;
		}
		const a = away(mid, end);
		const h = away(end, tip);
		return (
			(Math.acos(Math.max(-1, Math.min(1, a.f * h.f + a.s * h.s + a.u * h.u))) *
				180) /
			Math.PI
		);
	};
	test("hardly ever in each other as they are drawn, no wrist past its bend", () => {
		let bare = 0;
		let drawn = 0;
		let wrist = 0;
		const upright = (st: PlayerState): PlayerState => ({
			...st,
			apart: undefined,
		});
		const at = (st: PlayerState): Balls =>
			balls(skeleton(body, poseOf(st)), (p) => bodyPoint(st, p));
		for (let t = 0; t < tl.end; t += 100) {
			if (tl.fast.some(([a, b]) => t >= a && t < b)) {
				continue;
			}
			const sts: PlayerState[] = pids
				.map((pid) => evalPlayer(tl, pid, t))
				.filter((st) => st.shown)
				.map((st) => withBody(st, body));
			const now = sts.map(at);
			const was = sts.map((st) => at(upright(st)));
			for (let i = 0; i < sts.length; i++) {
				for (let j = i + 1; j < sts.length; j++) {
					if (Math.hypot(sts[i]!.x - sts[j]!.x, sts[i]!.y - sts[j]!.y) < 4) {
						bare += deep(was[i]!, was[j]!) > 0.15 ? 1 : 0;
						drawn += deep(now[i]!, now[j]!) > 0.15 ? 1 : 0;
					}
				}
			}
			const ball = evalBall(tl, t, () => body);
			handsOffBodies(sts, () => body, undefined, ball, { tl, t });
			for (const st of sts) {
				const q = poseOf(st);
				const held =
					st.holding || st.grip !== undefined ? holdOf(st, body, q) : undefined;
				const sk = clearAsDrawn(
					handsKeptOff(armsDrawn(st, body, q, held), st),
					st,
					body,
					q,
					held?.ball,
				);
				wrist = Math.max(wrist, bent(sk.armR), bent(sk.armL));
			}
		}
		assert.isAbove(bare, 20);
		assert.isBelow(drawn / bare, 0.5, `${drawn} of ${bare}`);
		assert.isBelow(wrist, 80);
	}, 120_000);
});
