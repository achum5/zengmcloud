import type { Limb, V3 } from "../poses.ts";
import { pow } from "../sameMath.ts";

// THE BALL THROWN, AND CAUGHT, BY HIS HANDS. A ball leaves a man's hands going
// as fast as they have brought it to, the way they were going: so the last of
// what his hands do with it is the way it flies, run back - from where they
// have it loaded, slowly at first, faster and faster, up to its own speed as it
// leaves them - and then on after it, till his arms are out. And caught, it
// goes on the way it came a little, his hands giving with it.
//
// (Read off film fifteen times a second, the snap of a throw is all gone: his
// arms were out and still long before, and the ball took off by itself, from
// rest.)
//
// All of it in the way he moves himself (feet, seconds, his own speed taken
// out).

export type Vec = readonly [x: number, y: number, z: number];

// How far back of where it leaves his hands they push it from (typical feet), as
// long as he has it that far back - and how it comes up to speed from there
// (from rest, by this power of the time gone).
export const LOADED = { pass: 1.5, shot: 1.45, soft: 1 } as const;
const PUSH = 2.4;
// (No less than this of it.)
const LOADED_LEAST = 0.45;
// (Never longer than this, however slow it leaves him: a lob, a finger roll.)
const PUSH_MOST = 260;
// THE WAY HIS HANDS GO WITH IT IS HIS MOVE'S, all of it: they wait for it where he
// has it back so far, this long at the most (ms), and make up for it as they push
// it. (Taken back again from where they had it up already, and up once more, he
// shot it twice.)
const WAITS = 120;
// Into it over this long, and all of it from then on (ms before it goes).
export const THROW_MOST = 500;
const WAITS_ALL = 250;
// (How long before it goes he is looked at, his hands on it.)
export const THROWN_AT = [0, 40, 80, 120, 170, 230, 300, 390] as const;

// What he has it in: each arm, and the ball, his own frame.
export type Hold = { armR: Limb; armL: Limb; ball: V3 };
// (Each of those off the shoulder of its arm - the ball, off the one's that it
// goes from.)
const KNOTS = ["endR", "midR", "endL", "midL", "ball"] as const;
export type Knot = Record<(typeof KNOTS)[number], V3>;
const knotOf = ({ armR, armL, ball }: Hold, left: boolean): Knot => {
	const off = (p: V3, { root }: Limb): V3 => ({
		f: p.f - root.f,
		s: p.s - root.s,
		u: p.u - root.u,
	});
	return {
		endR: off(armR.end, armR),
		midR: off(armR.mid, armR),
		endL: off(armL.end, armL),
		midL: off(armL.mid, armL),
		ball: off(ball, left ? armL : armR),
	};
};
export type Throw = {
	left: boolean;
	way: V3;
	pace: number;
	// How much further than his move he lets it go, his arm out.
	far: number;
	// From how far back he pushes it.
	back: number;
	// Where his hands have it, one after the other back from there: when (ms
	// before), how far it has to go yet till it leaves him, and how he has it then.
	when: number[];
	off: number[];
	knots: Knot[];
};
// (`holds`: him at each of THROWN_AT, as long as he has had it.)
export const throwOf = (
	holds: readonly Hold[],
	way: V3,
	pace: number,
	left: boolean,
	far: number,
	loaded: number,
): Throw => {
	const when: number[] = [];
	const off: number[] = [];
	const knots: Knot[] = [];
	const first = knotOf(holds[0]!, left);
	let furthest = -Infinity;
	for (const [i, h] of holds.entries()) {
		const k = i === 0 ? first : knotOf(h, left);
		const back =
			far +
			(first.ball.f - k.ball.f) * way.f +
			(first.ball.s - k.ball.s) * way.s +
			(first.ball.u - k.ball.u) * way.u;
		// (Only ever further back: what he does with it before that is his own.)
		if (back < furthest - BACK_AGAIN) {
			break;
		}
		furthest = Math.max(furthest, back);
		// (How far it has to go, round whichever way he brings it: not only how
		// far that is the way it goes. Up from his hip to over his head to throw
		// it flat was next to nothing of that, and all of it in one frame.)
		const last = knots.at(-1)?.ball;
		const by = last
			? off.at(-1)! +
				Math.hypot(k.ball.f - last.f, k.ball.s - last.s, k.ball.u - last.u)
			: far;
		if (last && by <= off.at(-1)! + 0.02) {
			continue;
		}
		when.push(THROWN_AT[i]!);
		off.push(by);
		knots.push(k);
	}
	const out: Throw = { left, way, pace, far, back: loaded, when, off, knots };
	for (let i = 0; i < 4; i++) {
		out.back = Math.min(
			loaded,
			Math.max(
				LOADED_LEAST * loaded,
				movedBack(out, pushFor(pace, out.back) + WAITS),
			),
		);
	}
	return out;
};
const BACK_AGAIN = 0.15;
// How long he pushes it, leaving at `v` (ms).
const pushFor = (v: number, back: number): number =>
	Math.min(PUSH_MOST, (1000 * PUSH * back) / Math.max(1, v));
// How far back his move has it, `ms` before.
const movedBack = ({ when, off }: Throw, ms: number): number => {
	for (let i = 1; i < when.length; i++) {
		if (ms < when[i]!) {
			const u = (ms - when[i - 1]!) / (when[i]! - when[i - 1]!);
			return off[i - 1]! + (off[i]! - off[i - 1]!) * u;
		}
	}
	return off.at(-1)!;
};
// How far back he has it, really.
const pushedBack = (th: Throw, ms: number, moved: number): number => {
	const D = pushFor(th.pace, th.back);
	const d = (th.pace * D) / (1000 * PUSH);
	const push = ms >= D ? d : d * (1 - pow(1 - ms / D, PUSH));
	// (Out as far as he lets it go by then - his move, a little short of that.)
	const as = moved - th.far * Math.max(0, 1 - ms / WAITS_ALL);
	const round = 0.12 * Math.min(1, ms / 60);
	const gap = as - push;
	const on = 0.5 * (as + push + Math.sqrt(gap * gap + round * round));
	const w = 1 - ease((ms - WAITS_ALL) / (THROW_MOST - WAITS_ALL));
	return moved + (on - moved) * w;
};
// WHERE HIS HANDS GO WITH IT FROM WHERE HIS MOVE HAS THEM, `ms` before it leaves
// him (each hand, each elbow, the ball) - and `along`, the ball on (or back) past
// all of the way his move has it, those of his hands with it that are on it.
export const pushedBy = (
	th: Throw,
	ms: number,
): { by: Knot; along: number } => {
	const { off, knots } = th;
	const had = movedBack(th, ms);
	const has = pushedBack(th, ms, had);
	const last = off.length - 1;
	const inside = (x: number) => Math.max(off[0]!, Math.min(off[last]!, x));
	const at = (x: number): readonly [i: number, u: number] => {
		let i = 0;
		while (i < last - 1 && x > off[i + 1]!) {
			i++;
		}
		return last === 0 ? [0, 0] : [i, (x - off[i]!) / (off[i + 1]! - off[i]!)];
	};
	const [i, u] = at(inside(has));
	const [j, v] = at(had);
	const by = {} as Knot;
	for (const k of KNOTS) {
		const a = knots[i]![k];
		const b = knots[Math.min(last, i + 1)]![k];
		const c = knots[j]![k];
		const d = knots[Math.min(last, j + 1)]![k];
		by[k] = {
			f: a.f + (b.f - a.f) * u - c.f - (d.f - c.f) * v,
			s: a.s + (b.s - a.s) * u - c.s - (d.s - c.s) * v,
			u: a.u + (b.u - a.u) * u - c.u - (d.u - c.u) * v,
		};
	}
	return { by, along: inside(has) - has };
};

// `ms` after: how far on after it his hands go from where they were as it left
// them, at `v` (feet) - and how much of them is there, not as his move has them:
// out there a moment, and back.
const AFTER = 55;
const OUT_FOR = 130;
export const FOLLOW_MOST = 480;
export const followsBy = (
	ms: number,
	v: number,
): readonly [on: number, w: number] => [
	((v * ms) / 1000) * Math.exp(-ms / AFTER),
	1 - ease((ms - OUT_FOR) / (FOLLOW_MOST - OUT_FOR)),
];

// (And how much they go on from there as his arms do: none as it leaves them,
// all of it by then.)
const RIDES = 160;
export const ridesBy = (ms: number): number => ease(ms / RIDES);

// (His wrists over by then, how far: 0 as it leaves them.)
const SNAPS = 90;
export const snapsBy = (ms: number): number => ease(ms / SNAPS);
// His hand round to point that way, `w` of the way.
export const handTo = (l: Limb, to: V3, w: number): Limb => {
	const { end, tip } = l;
	if (!tip || w <= 0) {
		return l;
	}
	const f = tip.f - end.f;
	const s = tip.s - end.s;
	const u = tip.u - end.u;
	const long = Math.hypot(f, s, u);
	const all = Math.max(1e-6, Math.hypot(to.f, to.s, to.u));
	const x = f + ((to.f / all) * long - f) * w;
	const y = s + ((to.s / all) * long - s) * w;
	const z = u + ((to.u / all) * long - u) * w;
	const k = long / Math.max(1e-6, Math.hypot(x, y, z));
	return {
		...l,
		tip: { f: end.f + x * k, s: end.s + y * k, u: end.u + z * k },
	};
};

// And caught, coming at `v`: how far on it goes, his hands with it.
const GIVES = 48;
export const GIVE_MOST = 360;
export const givesBy = (ms: number, v: number): number =>
	ms >= GIVE_MOST
		? 0
		: ((v * ms) / 1000) *
			Math.exp(-ms / GIVES) *
			(1 - ease((ms - GIVE_MOST / 2) / (GIVE_MOST / 2)));

// His arm, its hand gone by so much (his own frame, feet): his elbow the way it
// was - or, his hand under his shoulder, down and a little out as much as it is
// `eased`, not up beside him as a wing. (No further than his arm goes. `to`: his
// elbow out that way, off his shoulder, if not as it is.)
const NEARLY_OUT = 0.88;
const DOWN_OUT = [-0.3, 0.42, -0.86] as const;
export const armSent = (l: Limb, by: V3, eased: number, to?: V3): Limb => {
	const { root, mid, tip } = l;
	const A = Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u);
	const B = Math.hypot(l.end.f - mid.f, l.end.s - mid.s, l.end.u - mid.u);
	let f = l.end.f + by.f - root.f;
	let s = l.end.s + by.s - root.s;
	let u = l.end.u + by.u - root.u;
	const far = Math.max(1e-6, Math.hypot(f, s, u));
	// (All but out, less and less further out for as much more.)
	// (Or as far out as it is.)
	const near = Math.min(
		(A + B) * 0.99,
		Math.max(
			(A + B) * NEARLY_OUT,
			Math.hypot(l.end.f - root.f, l.end.s - root.s, l.end.u - root.u),
		),
	);
	const over = (A + B) * 0.995 - near;
	const d = Math.max(
		Math.abs(A - B) * 1.02,
		far < near ? far : near + over * (1 - Math.exp((near - far) / over)),
	);
	f *= d / far;
	s *= d / far;
	u *= d / far;
	const end = { f: root.f + f, s: root.s + s, u: root.u + u };
	const along = (A * A - B * B + d * d) / (2 * d);
	const h = Math.sqrt(Math.max(0, A * A - along * along));
	const [uf, us, uu] = [f / d, s / d, u / d];
	// (Square to the line from his shoulder to his hand.)
	const square = (x: number, y: number, z: number): Vec => {
		const k = x * uf + y * us + z * uu;
		const out = [x - uf * k, y - us * k, z - uu * k] as const;
		const n = Math.max(1e-6, Math.hypot(...out));
		return [out[0] / n, out[1] / n, out[2] / n];
	};
	const was = to
		? square(to.f, to.s, to.u)
		: square(mid.f - root.f, mid.s - root.s, mid.u - root.u);
	const side = root.s < 0 ? -1 : 1;
	const down = square(DOWN_OUT[0], side * DOWN_OUT[1], DOWN_OUT[2]);
	const w = eased * ease((0.35 - uu) / 0.7);
	const e = square(
		was[0] + (down[0] - was[0]) * w,
		was[1] + (down[1] - was[1]) * w,
		was[2] + (down[2] - was[2]) * w,
	);
	return {
		root,
		mid: {
			f: root.f + uf * along + e[0] * h,
			s: root.s + us * along + e[1] * h,
			u: root.u + uu * along + e[2] * h,
		},
		end,
		...(tip && {
			tip: {
				f: end.f + tip.f - l.end.f,
				s: end.s + tip.s - l.end.s,
				u: end.u + tip.u - l.end.u,
			},
		}),
	};
};

const ease = (x: number): number => {
	const u = Math.max(0, Math.min(1, x));
	return u * u * (3 - 2 * u);
};
