import { bodyPoint, type PlayerState } from "../court3d/evaluate.ts";
import {
	type Body,
	type HandOn,
	holdingToo,
	type Posed,
	skeleton,
	type V3,
	v3,
} from "../court3d/poses.ts";
import type { Pt3 } from "./geometry.ts";
import type { Move } from "./poses.ts";
import type { FieldPlayerState } from "./sprite.ts";

// MEN LOCKED UP WITH EACH OTHER. The director says who is on whom, and has
// them that far apart; how two bodies fit there is worked out here, off both
// of them as they are, the moment they are there: no helmet through another -
// each stood up by the other as far as it takes - and a blocker's hands flat
// on the front of the man he is on, a rusher's on his, wherever that is this
// instant, not held out in front of him past the man.

export type OnField = {
	// As the director has him, and as the engine draws him.
	of: FieldPlayerState;
	st: PlayerState & { posed: Posed };
	body: Body;
};

// What a man does with his hands into the man in front of him.
const INTO: ReadonlySet<Move> = new Set<Move>(["engage", "passSet", "drive"]);
// (Down on the turf, or flying: nobody stands him up.)
const DOWN: ReadonlySet<Move> = new Set<Move>([
	"prone",
	"supine",
	"dive",
	"smother",
	"smothered",
	"diveCatch",
	"tackled",
	"tackledBack",
	"getUp",
	"getUpBack",
	"pileIn",
	"pileDive",
	"pileTop",
	"overPile",
	"offPile",
	"offTop",
]);
// Nobody further off than this is anybody's to lock up with (feet).
const NEAR = 4.6;
// A helmet and its facemask, one to another, middle to middle.
const HEADS = 1.16;
// (Stood up no straighter than this, degrees of lean.)
const UPRIGHT = 3;
// Where his hands go: so far up the man's trunk from his hips to his
// shoulders, off the middle of him to his front, and out to each side - and
// from how far off, chest to chest, and how far round to the side of him (of
// the way), he starts to reach for it, and has it. (A little at a time, all of it: a man
// let go of, gone past or put on the ground leaves his hands as they were.)
const CHEST = { up: 0.74, out: 0.56, side: 0.33 };
const REACH: readonly [number, number] = [3.5, 2.5];
const AHEAD: readonly [number, number] = [-0.15, 0.9];

const ease = (a: number, b: number, x: number) => {
	const t = Math.min(1, Math.max(0, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};
// (How much of him is at it: all, or coming into it from something else.)
const at = (st: FieldPlayerState, moves: ReadonlySet<Move>) => {
	const { from } = st;
	const now = moves.has(st.move) ? 1 : 0;
	return from ? now * (1 - from.w) + (moves.has(from.move) ? from.w : 0) : now;
};
const mix = (a: V3, b: V3, t: number): V3 =>
	v3(a.f + (b.f - a.f) * t, a.s + (b.s - a.s) * t, a.u + (b.u - a.u) * t);
const unit = (f: number, s: number, u: number): V3 => {
	const l = Math.hypot(f, s, u) || 1;
	return v3(f / l, s / l, u / l);
};
// A point of the field in his own frame (bodyPoint the other way).
const own = (st: PlayerState, p: Pt3): V3 => {
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const dx = p.x - st.x;
	const dy = p.y - st.y;
	return v3(dx * c + dy * s, dx * s - dy * c, p.z - st.z);
};

// HOLD OF HIM, bringing him down (see wrapUp.ts): both arms round him at the
// waist - round either side of him as he stands, and over him and under him
// as the two of them go down - from wherever his shoulders are this instant to
// wherever that man's waist is: a hand past the far side of him each way, his
// forearms on him.
const ROUND = {
	// So far up from his hips to his chest; out to each side of the middle of
	// him; and so far past the middle of him, his hands closing on each other
	// behind him by so much.
	up: 0.12,
	out: 0.7,
	past: 0.42,
	close: 0.3,
	// (From this far off, shoulders to waist, feet: all the way there by the
	// second.)
	reach: [3.4, 2.4] as readonly [number, number],
	// (A hand no lower than this over the turf, feet.)
	turf: 0.22,
};
const armsRound = (me: OnField, men: readonly OnField[]): Posed | undefined => {
	const { id, w } = me.of.on!;
	const him = men.find((o) => o.of.id === id);
	if (!him) {
		return undefined;
	}
	const mine = skeleton(me.body, me.st.posed);
	const his = skeleton(him.body, him.st.posed);
	const hips = bodyPoint(him.st, his.pelvis);
	const chest = bodyPoint(him.st, his.chest);
	const from = bodyPoint(me.st, mine.chest);
	const at3 = (u: number): Pt3 => ({
		x: hips.x + (chest.x - hips.x) * u,
		y: hips.y + (chest.y - hips.y) * u,
		z: hips.z + (chest.z - hips.z) * u,
	});
	const waist = at3(ROUND.up);
	const dir = (x: number, y: number, z: number): Pt3 => {
		const l = Math.hypot(x, y, z) || 1;
		return { x: x / l, y: y / l, z: z / l };
	};
	// (Up him; in at him, square to that; and across, to my left.)
	const up = dir(chest.x - hips.x, chest.y - hips.y, chest.z - hips.z);
	const gone = {
		x: waist.x - from.x,
		y: waist.y - from.y,
		z: waist.z - from.z,
	};
	const far = Math.hypot(gone.x, gone.y, gone.z);
	const along = gone.x * up.x + gone.y * up.y + gone.z * up.z;
	const into = dir(
		gone.x - up.x * along,
		gone.y - up.y * along,
		gone.z - up.z * along,
	);
	const left = {
		x: up.y * into.z - up.z * into.y,
		y: up.z * into.x - up.x * into.z,
		z: up.x * into.y - up.y * into.x,
	};
	const held = w * ease(...ROUND.reach, far);
	if (held <= 0) {
		return undefined;
	}
	const wide = ROUND.out * (him.body.depth / 0.62) ** 0.5;
	const way = (x: number, y: number, z: number): V3 => {
		const o = own(me.st, { x: me.st.x + x, y: me.st.y + y, z: me.st.z + z });
		return unit(o.f, o.s, o.u);
	};
	const hand = (side: 1 | -1): HandOn => {
		const at = own(me.st, {
			x: waist.x + left.x * wide * side + into.x * ROUND.past,
			y: waist.y + left.y * wide * side + into.y * ROUND.past,
			z: Math.max(
				ROUND.turf,
				waist.z + left.z * wide * side + into.z * ROUND.past,
			),
		});
		const close = -side * ROUND.close * 3;
		return {
			at,
			fingers: way(
				into.x + left.x * close,
				into.y + left.y * close,
				into.z + left.z * close,
			),
			palm: way(
				-left.x * side - into.x * 0.3,
				-left.y * side - into.y * 0.3,
				-left.z * side - into.z * 0.3,
			),
			elbow: way(
				left.x * side * 0.9 - up.x * 0.35,
				left.y * side * 0.9 - up.y * 0.35,
				left.z * side * 0.9 - up.z * 0.35,
			),
			w: held,
		};
	};
	return holdingToo(me.body, me.st.posed, {
		lean: 0,
		knee: 0,
		nod: 0,
		R: hand(-1),
		L: hand(1),
	});
};

// A man moving himself (see nflMover.ts), all of him from his hips up `deg` back
// up off what he is leant into: his joints, each across him, up and ahead (see
// court3d/mover/men.ts jointsOf): his hips and legs the first eight, his
// shoulders the twelfth and the one after.
const LEGS = 8;
const bentBack = (j: Float32Array, deg: number): Float32Array => {
	const out = Float32Array.from(j);
	const c = Math.cos((deg * Math.PI) / 180);
	const s = Math.sin((deg * Math.PI) / 180);
	const up = (j[1]! + j[4]!) / 2;
	const on = (j[2]! + j[5]!) / 2;
	for (let k = LEGS * 3; k < j.length; k += 3) {
		const u = j[k + 1]! - up;
		const f = j[k + 2]! - on;
		out[k + 1] = up + u * c + f * s;
		out[k + 2] = on + f * c - u * s;
	}
	return out;
};

// (How far he leans, hips to shoulders, degrees.)
const leanOf = (j: Float32Array): number => {
	const u = j[34]! + j[37]! - j[1]! - j[4]!;
	const f = j[35]! + j[38]! - j[2]! - j[5]!;
	return (Math.atan2(f, u) * 180) / Math.PI;
};

export const lockedUp = (men: readonly OnField[]): OnField[] => {
	const out = [...men];
	// (And how much each pair is on its feet, both of them.)
	const pairs: [number, number, number][] = [];
	for (let i = 0; i < out.length; i++) {
		for (let j = i + 1; j < out.length; j++) {
			const a = out[i]!;
			const b = out[j]!;
			// (Every two of them, every picture: most are nowhere near each other.)
			const dx = a.st.x - b.st.x;
			const dy = a.st.y - b.st.y;
			if (dx * dx + dy * dy >= NEAR * NEAR) {
				continue;
			}
			const up = 1 - Math.max(at(a.of, DOWN), at(b.of, DOWN));
			if (up > 0) {
				pairs.push([i, j, up]);
			}
		}
	}
	const headOf = (m: OnField) =>
		bodyPoint(m.st, skeleton(m.body, m.st.posed).head);
	const stoodUp = (m: OnField, way: Pt3, by: number): OnField => {
		const { posed } = m.st;
		const sk = skeleton(m.body, posed);
		// (As much as he is leant into it that way.)
		const into = way.x * Math.cos(m.st.yaw) + way.y * Math.sin(m.st.yaw);
		const tall = Math.max(
			1,
			Math.hypot(sk.head.f - sk.pelvis.f, sk.head.u - sk.pelvis.u),
		);
		const deg = Math.max(0, into) * (by / tall) * (180 / Math.PI);
		const back = (lean: number) => Math.max(0, Math.min(deg, lean - UPRIGHT));
		const lean = posed.lean - back(posed.lean);
		const { moved } = posed;
		const own = moved ? back(leanOf(moved.j)) : 0;
		if (lean === posed.lean && own === 0) {
			return m;
		}
		return {
			...m,
			st: {
				...m.st,
				posed: {
					...posed,
					lean,
					...(moved && {
						moved: { ...moved, j: bentBack(moved.j, own) },
					}),
				},
			},
		};
	};
	for (let round = 0; round < 3; round++) {
		for (const [i, j, up] of pairs) {
			const a = headOf(out[i]!);
			const b = headOf(out[j]!);
			const d = Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z);
			if (d >= HEADS) {
				continue;
			}
			const flat = Math.hypot(b.x - a.x, b.y - a.y) || 1e-3;
			const way = { x: (b.x - a.x) / flat, y: (b.y - a.y) / flat, z: 0 };
			const by = ((HEADS - d) / 2) * up;
			out[i] = stoodUp(out[i]!, way, by);
			out[j] = stoodUp(out[j]!, { x: -way.x, y: -way.y, z: 0 }, by);
		}
	}
	// Their hands, on each other as they are now.
	const stood = [...out];
	for (const [i, me] of stood.entries()) {
		const round = me.of.on && armsRound(me, stood);
		if (round) {
			out[i] = { ...me, st: { ...me.st, posed: round } };
			continue;
		}
		const hands = at(me.of, INTO);
		if (hands <= 0) {
			continue;
		}
		// (Between two men as he goes from one to the other: his hands go
		// from one to the other too.)
		let w = 0;
		let all = 0;
		let my: Pt3 | undefined;
		const R = { x: 0, y: 0, z: 0 };
		const L = { x: 0, y: 0, z: 0 };
		for (const [a, b, up] of pairs) {
			const him = stood[a === i ? b : b === i ? a : -1];
			if (!him || him.st.team === me.st.team) {
				continue;
			}
			const d = Math.hypot(him.st.x - me.st.x, him.st.y - me.st.y) || 1;
			const ahead = own(me.st, { x: him.st.x, y: him.st.y, z: me.st.z }).f / d;
			const round = up * ease(...AHEAD, ahead);
			if (round <= 0) {
				continue;
			}
			const sk = skeleton(him.body, him.st.posed);
			const his = bodyPoint(him.st, sk.chest);
			my ??= bodyPoint(me.st, skeleton(me.body, me.st.posed).chest);
			const held =
				round * ease(...REACH, Math.hypot(his.x - my.x, his.y - my.y));
			if (held <= 0) {
				continue;
			}
			const mid = bodyPoint(him.st, mix(sk.pelvis, sk.chest, CHEST.up));
			const flat = Math.hypot(me.st.x - mid.x, me.st.y - mid.y) || 1;
			// (Heavier men, deeper through the chest.)
			const out_ = (CHEST.out * (him.body.depth / 0.62) ** 0.5) / flat;
			const share = held * held;
			for (const [to, side] of [
				[R, -CHEST.side],
				[L, CHEST.side],
			] as const) {
				const s = Math.sin(me.st.yaw);
				const c = Math.cos(me.st.yaw);
				to.x += share * (mid.x + (me.st.x - mid.x) * out_ + side * s);
				to.y += share * (mid.y + (me.st.y - mid.y) * out_ - side * c);
				to.z += share * mid.z;
			}
			w = Math.max(w, held);
			all += share;
		}
		if (all <= 0) {
			continue;
		}
		const hand = (to: Pt3, side: 1 | -1): HandOn => {
			const p = own(me.st, { x: to.x / all, y: to.y / all, z: to.z / all });
			// (His wrist, under and behind his palm.)
			return {
				at: v3(p.f - 0.12, p.s, p.u - 0.2),
				fingers: unit(0.35, side * 0.12, 0.9),
				palm: unit(1, 0, -0.1),
				elbow: unit(-0.25, side * 0.6, -0.75),
				w: w * hands,
			};
		};
		out[i] = {
			...me,
			st: {
				...me.st,
				posed: holdingToo(me.body, me.st.posed, {
					lean: 0,
					knee: 0,
					nod: 0,
					R: hand(R, -1),
					L: hand(L, 1),
				}),
			},
		};
	}
	return out;
};
