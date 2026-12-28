import {
	type Body,
	type HandOn,
	mouthOf,
	type Posed,
	skeleton,
	type V3,
} from "../court3d/poses.ts";
import type { FieldPlayerState } from "./sprite.ts";

// A DRINK (the move "drink"): the bottle up over his face mask and tipped to
// his mouth through it - to his lips, his helmet off - his elbow high, his
// thumb down by its lid; a squirt or two, and down.

// Up over the first of this, there till the last (of the move).
const UP = [0.05, 0.24] as const;
const DOWN = [0.8, 0.96] as const;
// Its spout: this far from his mouth, his helmet on or off (feet); the way its
// foot goes from there, up and out in front of him; and how far along it his
// hand is, moved so much with each squirt.
const SPOUT: Record<"on" | "off", V3> = {
	on: { f: 0.52, s: -0.05, u: 0.2 },
	off: { f: 0.1, s: 0, u: 0.03 },
};
const FOOT: V3 = { f: 0.6, s: -0.28, u: 0.75 };
const SPOUT_TO_HAND = 0.32;
const SQUIRT = 0.05;
// The way his fingers go round it, and his elbow.
const FINGERS: V3 = { f: 0.1, s: 0.94, u: 0.27 };
const ELBOW: V3 = { f: 0.4, s: -0.9, u: 0.05 };
// The middle of his fist, on past his wrist (heights).
const FIST = 0.062;

const smooth = (x: number) => {
	const t = Math.min(1, Math.max(0, x));
	return t * t * (3 - 2 * t);
};
const unit = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};
const foot = unit(FOOT);
const across = FINGERS.f * foot.f + FINGERS.s * foot.s + FINGERS.u * foot.u;
const fingers = unit({
	f: FINGERS.f - foot.f * across,
	s: FINGERS.s - foot.s * across,
	u: FINGERS.u - foot.u * across,
});
// (His palm to it, his thumb to its spout.)
const palm: V3 = {
	f: foot.u * fingers.s - foot.s * fingers.u,
	s: foot.f * fingers.u - foot.u * fingers.f,
	u: foot.s * fingers.f - foot.f * fingers.s,
};
// (The other way round, in his left.)
const sided = (v: V3, side: 1 | -1): V3 => ({ ...v, s: v.s * side });

// How far up to his mouth it is, and the way it points, its foot to its spout.
export const tippedAt = (
	st: Pick<FieldPlayerState, "phase" | "from" | "mirrored">,
): { w: number; way: V3 } => ({
	w:
		smooth((st.phase - UP[0]) / (UP[1] - UP[0])) *
		(1 - smooth((st.phase - DOWN[0]) / (DOWN[1] - DOWN[0]))) *
		(1 - (st.from?.w ?? 0)),
	way: sided({ f: -foot.f, s: -foot.s, u: -foot.u }, st.mirrored ? -1 : 1),
});

export const withDrink = (
	st: FieldPlayerState,
	q: Posed,
	body: Body,
): Posed => {
	const { w } = st.move === "drink" ? tippedAt(st) : { w: 0 };
	if (w === 0) {
		return q;
	}
	const side = st.mirrored ? -1 : 1;
	const mouth = mouthOf(body, skeleton(body, q).head);
	const spout = SPOUT[st.bare ? "off" : "on"];
	const far = SPOUT_TO_HAND + SQUIRT * Math.sin(st.phase * 40);
	const from = (k: "f" | "s" | "u") =>
		spout[k] + foot[k] * far - fingers[k] * body.H * FIST;
	const hand: HandOn = {
		at: {
			f: mouth.f + from("f"),
			s: mouth.s + from("s") * side,
			u: mouth.u + from("u"),
		},
		fingers: sided(fingers, side),
		palm: sided(palm, side),
		elbow: sided(unit(ELBOW), side),
		w,
	};
	return {
		...q,
		holdOn: {
			lean: 0,
			knee: 0,
			nod: 0,
			...q.holdOn,
			...(st.mirrored ? { L: hand } : { R: hand }),
		},
	};
};
