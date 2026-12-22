import type { Skeleton, V3 } from "./poses.ts";
import { sameHypot } from "./sameMath.ts";

// SOMETHING HELD UP BY ITS TWO TOP CORNERS, HANGING FROM THEM (see poses.ts
// Pose.hung): his new jersey by its shoulders, its back to whoever he shows
// it to. Each hand comes to its corner from outside and a little under it,
// the way his forearm brings it, its back to them; the cloth pinched
// between his thumb, behind it, and his first finger bent over in front -
// so nothing of his hands is over what is on it. (As men hold them up for
// the photographers: seen in the pictures of real press conferences.)
//
// The way his left hand's fingers go from his wrist (his right's in from the
// other side), and the way its palm faces: back at him, and down.
export const HUNG_FINGERS: V3 = { f: 0.5, s: -0.78, u: 0.36 };
export const HUNG_PALM: V3 = { f: -0.8, s: 0, u: -0.6 };
// How far apart its corners are in his hands (feet): a player's jersey, some
// 8% bigger than it was sewn (it is drawn as big as his hands have it).
export const HUNG_APART = 1.17;
// How far each elbow swings out (degrees).
export const HUNG_FLARE = 26;
// Where the cloth is in his hand: so far along it from his wrist, so far out
// of its palm (of his height).
const PINCH = { along: 0.066, palm: 0.012 } as const;

const unit = (v: V3): V3 => {
	const l = sameHypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};
const FINGERS = unit(HUNG_FINGERS);
// (Square to the way his fingers go.)
const palmFor = (h: V3): V3 => {
	const p = HUNG_PALM;
	const k = p.f * h.f + p.s * h.s + p.u * h.u;
	return unit({ f: p.f - h.f * k, s: p.s - h.s * k, u: p.u - h.u * k });
};

// How far his wrist is from the corner in it, his fingers going `h`.
const pinchOf = (h: V3, tall: number): V3 => {
	const p = palmFor(h);
	const a = PINCH.along * tall;
	const b = PINCH.palm * tall;
	return {
		f: h.f * a + p.f * b,
		s: h.s * a + p.s * b,
		u: h.u * a + p.u * b,
	};
};

// His wrist (`side`: 1 his left, -1 his right), for that corner of it to be
// at `at`; and the way his fingers go.
export const hungWrist = (at: V3, side: 1 | -1, tall: number) => {
	const fingers = { ...FINGERS, s: FINGERS.s * side };
	const d = pinchOf(fingers, tall);
	return {
		wrist: { f: at.f - d.f, s: at.s - d.s, u: at.u - d.u },
		fingers,
	};
};

// Where its corners are, as his hands have them (`sk` his skeleton as he is
// posed), in his frame: the one in his right hand, the one in his left.
export const hungCorners = (sk: Skeleton, tall: number): { r: V3; l: V3 } => {
	const one = ({ end, tip }: { end: V3; tip?: V3 }): V3 => {
		const t = tip ?? end;
		const d = pinchOf(
			unit({ f: t.f - end.f, s: t.s - end.s, u: t.u - end.u }),
			tall,
		);
		return { f: end.f + d.f, s: end.s + d.s, u: end.u + d.u };
	};
	return { r: one(sk.armR), l: one(sk.armL) };
};
