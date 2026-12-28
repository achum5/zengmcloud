import { makeCourtRng } from "../courtRng.ts";
import type { OffHead } from "../court3d/evaluate.ts";
import {
	type Body,
	type HandOn,
	type Pose,
	type Posed,
	type Skeleton,
	skeleton,
	type V3,
} from "../court3d/poses.ts";
import type { Move } from "./poses.ts";
import type { FieldPlayerState } from "./sprite.ts";

// HIS HELMET, OFF HIS HEAD (FieldPlayerState.bare): hung from his left hand by
// its facemask, or - sat down, or with something in both hands - on the turf by
// his foot, as he goes over from one to the other in between.

// Where on it (his head's units: across his face, down it, out of it - see
// helmet.py): the bar under his eyes his fingers go over, the one over his
// chin, and the foot of its shell and its mask, that it stands on.
const BAR = [0, 72, 270] as const;
const CHIN = [0, 108, 272] as const;
const FOOT = [0, 157, 0] as const;
// (Hung so, its weight straight under the bar: tipped back this far.)
const TIPPED = (20 * Math.PI) / 180;
// Held up high: his forearm pointing up from so much of straight up to so much,
// it goes over from hung to stood up on his fist, facing the way he does.
const RAISED = [0, 0.55] as const;
// The bar in the crook of his fingers: so far of the way from his wrist to the
// ends of them, held out, and so far in under his palm (feet).
const CROOK = 0.6;
const UNDER = 0.05;
// Its weight on his arm, down by his side: drawn nearly straight, a little out
// from him, clear of his leg (degrees) - none of it with his arm up in front of
// him this far.
const HUNG = { sh: 4, el: 9, ab: 15, wr: 0 };
const UP_FROM = 45;
const UP_BY = 85;
// Set down: by his left foot, this far out from it and ahead of it (feet),
// turned from the way he faces no more than so far (radians).
const BY_FOOT = { s: 0.62, f: 0.3 };
const TURNED = 0.9;

const SET_DOWN: ReadonlySet<Move> = new Set<Move>(["sit", "tablet", "hands"]);

const mix = (a: V3, b: V3, w: number): V3 => ({
	f: a.f + (b.f - a.f) * w,
	s: a.s + (b.s - a.s) * w,
	u: a.u + (b.u - a.u) * w,
});
const unit = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};
const on = (v: V3, w: V3, k: number): V3 => ({
	f: v.f + w.f * k,
	s: v.s + w.s * k,
	u: v.u + w.u * k,
});
const dot = (a: V3, b: V3) => a.f * b.f + a.s * b.s + a.u * b.u;

// TAKEN OFF (the move "helmetOff"): both hands up to the sides of it, up off
// his head by the first of these shares of the move to the second, this far
// (feet), and down in his left by the third.
const OFF = { from: 0.28, up: 0.5, by: 1 };
const LIFTED = { f: 0.18, u: 0.95 };
// (Down round the front of him, not through him: so far out, half way.)
const ROUND: V3 = { f: 1.05, s: 0.4, u: 0 };
// (Its middle; and his wrists from it there: out either side of it, back and
// down, his fingers up over it.)
const MIDDLE = [0, -34, -6] as const;
const SIDES = { f: -0.02, s: 0.5, u: -0.32 };

const smooth = (x: number) => {
	const t = Math.min(1, Math.max(0, x));
	return t * t * (3 - 2 * t);
};

type Way = Omit<OffHead, "hand">;
// (From one to another, so far.)
const between = (a: Way, b: Way, w: number): Way => {
	const out = unit(mix(a.out, b.out, w));
	const d = mix(a.down, b.down, w);
	const by = (k: 0 | 1 | 2) => a.by[k] + (b.by[k] - a.by[k]) * w;
	return {
		by: [by(0), by(1), by(2)],
		at: mix(a.at, b.at, w),
		out,
		down: unit(on(d, out, -dot(d, out))),
	};
};

// (`down`: hung, however far up his hand is - on its way down to his side.)
const inHand = (sk: Skeleton, down = false): Way => {
	const { mid, end, tip = end } = sk.armL;
	// (His fingers in under the bar toward him: its crown out from him, the
	// open foot of it in by his leg.)
	const IN: V3 = { f: 0, s: -1, u: 0 };
	const c = Math.cos(TIPPED);
	const s = Math.sin(TIPPED);
	const at = on(mix(end, tip, CROOK), IN, UNDER);
	const hung: Way = {
		by: BAR,
		at,
		out: { f: 0, s, u: c },
		down: { f: 0, s: -c, u: s },
	};
	const up = unit({ f: end.f - mid.f, s: end.s - mid.s, u: end.u - mid.u }).u;
	const w = down ? 0 : smooth((up - RAISED[0]) / (RAISED[1] - RAISED[0]));
	return w <= 0
		? hung
		: between(
				hung,
				{
					by: CHIN,
					at,
					out: { f: 1, s: 0, u: 0 },
					down: { f: 0, s: 0, u: -1 },
				},
				w,
			);
};
const onTurf = (sk: Skeleton, id: number, z: number): Way => {
	const { end } = sk.legL;
	const a = (makeCourtRng(`helmet|${id}`)() - 0.5) * 2 * TURNED;
	return {
		by: FOOT,
		at: { f: end.f + BY_FOOT.f, s: end.s + BY_FOOT.s, u: -z },
		out: { f: Math.cos(a), s: Math.sin(a), u: 0 },
		down: { f: 0, s: 0, u: -1 },
	};
};

// How much of it is set down.
const setDown = (st: FieldPlayerState): number => {
	const down = (m: { move: Move }) => (SET_DOWN.has(m.move) ? 1 : 0);
	return st.from
		? down(st) * (1 - st.from.w) + down(st.from) * st.from.w
		: down(st);
};

// Being taken off: its middle so far through the move.
const lifted = (sk: Skeleton, phase: number): V3 => {
	const w = smooth((phase - OFF.from) / (OFF.up - OFF.from));
	return on(sk.head, { f: LIFTED.f, s: 0, u: LIFTED.u }, w);
};
const handUp = (at: V3, side: 1 | -1, w: number): HandOn => ({
	at: {
		f: at.f + SIDES.f,
		s: at.s + SIDES.s * side,
		u: at.u + SIDES.u,
	},
	fingers: unit({ f: 0.1, s: -0.12 * side, u: 1 }),
	palm: { f: 0, s: -side, u: 0 },
	elbow: unit({ f: 0.7, s: 0.8 * side, u: -0.5 }),
	w,
});

// His arm with its weight on it, so much.
const weighed = (q: Pose, w: number): Pose => {
	const to = (a: number, b: number) => a + (b - a) * w;
	return {
		...q,
		shF: to(q.shF, HUNG.sh),
		elF: to(q.elF, HUNG.el),
		abF: to(q.abF, Math.max(q.abF, HUNG.ab)),
		wrF: to(q.wrF, HUNG.wr),
	};
};

// HIS ARMS WITH IT, of the pose he is in.
export const withHelmet = (
	st: FieldPlayerState,
	q: Pose,
	body: Body,
): Posed => {
	if (st.move === "helmetOff" && st.phase < OFF.by) {
		const { phase } = st;
		const at = lifted(skeleton(body, q), phase);
		const w = smooth(phase / OFF.from) * (1 - (st.from?.w ?? 0));
		const off = smooth((phase - OFF.up) / (OFF.by - OFF.up));
		const right = smooth((phase - OFF.up) / ((OFF.by - OFF.up) * 0.6));
		return {
			...weighed(q, off),
			holdOn: {
				lean: 0,
				knee: 0,
				nod: 0,
				R: handUp(at, -1, w * (1 - right)),
				L: handUp(on(at, ROUND, Math.sin(Math.PI * off)), 1, w * (1 - off)),
			},
		};
	}
	return st.bare
		? weighed(
				q,
				smooth((UP_BY - q.shF) / (UP_BY - UP_FROM)) * (1 - setDown(st)),
			)
		: q;
};

export const helmetOff = (
	st: FieldPlayerState,
	posed: Posed,
	body: Body,
	z: number,
): OffHead | undefined => {
	const taking =
		st.move === "helmetOff" && st.phase > OFF.from && st.phase < OFF.by;
	if (!st.bare && !taking) {
		return undefined;
	}
	const sk = skeleton(body, posed);
	if (taking) {
		const up: Way = {
			by: MIDDLE,
			at: lifted(sk, st.phase),
			out: { f: 1, s: 0, u: 0 },
			down: { f: 0, s: 0, u: -1 },
		};
		const w = smooth((st.phase - OFF.up) / (OFF.by - OFF.up));
		const way = w > 0 ? between(up, inHand(sk, true), w) : up;
		return {
			...way,
			at: on(way.at, ROUND, Math.sin(Math.PI * w)),
			hand: "L",
			far: smooth((st.phase - OFF.from) / (OFF.up - OFF.from)),
		};
	}
	const w = setDown(st);
	if (w <= 0) {
		return { ...inHand(sk), hand: "L" };
	}
	const turf = onTurf(sk, st.id, z);
	if (w >= 1) {
		return turf;
	}
	return { ...between(inHand(sk), turf, w), ...(w < 0.5 && { hand: "L" }) };
};
