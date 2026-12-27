import { bodyPoint, type PlayerState } from "../court3d/evaluate.ts";
import {
	type Body,
	type HandOn,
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
// from how far off he starts to reach for it.
const CHEST = { up: 0.74, out: 0.56, side: 0.33 };
const REACH = [3.9, 3.1] as const;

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

export const lockedUp = (men: readonly OnField[]): OnField[] => {
	const out = men.map((m) => ({ ...m }));
	const pairs: [number, number][] = [];
	for (let i = 0; i < out.length; i++) {
		for (let j = i + 1; j < out.length; j++) {
			const a = out[i]!;
			const b = out[j]!;
			if (
				Math.hypot(a.st.x - b.st.x, a.st.y - b.st.y) < NEAR &&
				at(a.of, DOWN) === 0 &&
				at(b.of, DOWN) === 0
			) {
				pairs.push([i, j]);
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
		const lean = Math.max(Math.min(posed.lean, UPRIGHT), posed.lean - deg);
		return lean === posed.lean
			? m
			: { ...m, st: { ...m.st, posed: { ...posed, lean } } };
	};
	for (let round = 0; round < 3; round++) {
		for (const [i, j] of pairs) {
			const a = headOf(out[i]!);
			const b = headOf(out[j]!);
			const d = Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z);
			if (d >= HEADS) {
				continue;
			}
			const flat = Math.hypot(b.x - a.x, b.y - a.y) || 1e-3;
			const way = { x: (b.x - a.x) / flat, y: (b.y - a.y) / flat, z: 0 };
			const by = (HEADS - d) / 2;
			out[i] = stoodUp(out[i]!, way, by);
			out[j] = stoodUp(out[j]!, { x: -way.x, y: -way.y, z: 0 }, by);
		}
	}
	// Their hands, on each other as they are now.
	const stood = [...out];
	for (const [i, me] of stood.entries()) {
		const hands = at(me.of, INTO);
		if (hands <= 0) {
			continue;
		}
		let on: OnField | undefined;
		let best = REACH[0];
		for (const [a, b] of pairs) {
			const k = a === i ? b : b === i ? a : -1;
			const him = stood[k];
			if (!him || him.st.team === me.st.team) {
				continue;
			}
			const d = Math.hypot(him.st.x - me.st.x, him.st.y - me.st.y);
			const ahead =
				own(me.st, { x: him.st.x, y: him.st.y, z: me.st.z }).f / (d || 1);
			if (d < best && ahead > 0.45) {
				best = d;
				on = him;
			}
		}
		if (!on) {
			continue;
		}
		const w = hands * ease(REACH[0], REACH[1], best);
		const sk = skeleton(on.body, on.st.posed);
		const mid = bodyPoint(on.st, mix(sk.pelvis, sk.chest, CHEST.up));
		const flat = Math.hypot(me.st.x - mid.x, me.st.y - mid.y) || 1;
		const n = { x: (me.st.x - mid.x) / flat, y: (me.st.y - mid.y) / flat };
		// (Heavier men, deeper through the chest.)
		const out_ = CHEST.out * (on.body.depth / 0.62) ** 0.5;
		const hand = (side: 1 | -1): HandOn => {
			const c = Math.cos(me.st.yaw);
			const s = Math.sin(me.st.yaw);
			const p = own(me.st, {
				x: mid.x + n.x * out_ + side * CHEST.side * s,
				y: mid.y + n.y * out_ - side * CHEST.side * c,
				z: mid.z,
			});
			// (His wrist, under and behind his palm.)
			return {
				at: v3(p.f - 0.12, p.s, p.u - 0.2),
				fingers: unit(0.35, side * 0.12, 0.9),
				palm: unit(1, 0, -0.1),
				elbow: unit(-0.25, side * 0.6, -0.75),
				w,
			};
		};
		out[i] = {
			...me,
			st: {
				...me.st,
				posed: {
					...me.st.posed,
					holdOn: { lean: 0, knee: 0, nod: 0, R: hand(-1), L: hand(1) },
				},
			},
		};
	}
	return out;
};
