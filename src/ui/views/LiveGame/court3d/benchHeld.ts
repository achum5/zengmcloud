// WHAT A MAN ON THE BENCH HAS IN HIS HAND (see benchLife.ts): his squeeze
// bottle, from the bottom of his reach down beside his chair for it, up to
// his mouth and down again; his towel, from the back of his chair, wiped
// over his face and back; his towel waved over his head, up out of his
// chair for a big play. Built in Blender (tools/court3d-arena/held.py)
// and drawn with the photographers' gear (see gpu/gear.ts), in his team's
// color: where it is in his hand, as his hand is posed.

import { BENCH_WATCHING } from "./benchLife.ts";
import type { PlayerState } from "./evaluate.ts";
import type { HandGrip } from "./sculpt.ts";
import {
	type AnimName,
	type Body,
	mouthOf,
	type Skeleton,
	towelSwing,
	type V3,
} from "./poses.ts";

// Which piece, and over which of each act (its phase) it is in his hand.
const IN_HAND: Partial<
	Record<AnimName, { piece: "bottle" | "towel"; from: number; to: number }>
> = {
	benchDrink: { piece: "bottle", from: 0.19, to: 0.9 },
	benchTowel: { piece: "towel", from: 0.17, to: 0.86 },
	benchUpTowel: { piece: "towel", from: 0, to: 2 },
};
export const HOLDING: ReadonlySet<string> = new Set(Object.keys(IN_HAND));

// (His hand round it: so far from his wrist out to his fingertips.)
const PALM = 0.45;
// The bottle tipped up to his mouth, its spout to it, once his hand is
// nearer it than the first of these (feet) - all the way by the second;
// upright, his hand any further from it.
const TIP_FROM = 1.3;
const TIP_BY = 0.6;
// His towel waved over his head, hanging from his fist: how far it swings
// out either way (degrees), with his arm (see poses.ts towelSwing).
const SWING_OUT = 30;

const norm = (v: V3): V3 => {
	const l = Math.hypot(v.f, v.s, v.u) || 1;
	return { f: v.f / l, s: v.s / l, u: v.u / l };
};

// WHERE IT IS: its name (undefined: nothing in his hand now), and in `out`
// from `o` its sixteen numbers as gear.ts draws it (see PER_ONE) - where he
// is, its grip in his hand (his frame), its forward and its up there, and
// its color (`color`, his team's: red, green, blue 0 to 1). `sk` his
// skeleton as he is posed.
export const heldBy = (
	st: Pick<PlayerState, "x" | "y" | "z" | "yaw" | "anim" | "phase" | "mirror">,
	sk: Skeleton,
	body: Body,
	color: readonly [number, number, number],
	out: Float32Array,
	o = 0,
): string | undefined => {
	const h = IN_HAND[st.anim];
	if (!h || st.phase < h.from || st.phase > h.to) {
		return undefined;
	}
	// (The hand that does it: his right, or his left the other way round.)
	const arm = st.mirror ? sk.armL : sk.armR;
	const w = arm.end;
	const t = arm.tip ?? w;
	const grip: V3 = {
		f: w.f + (t.f - w.f) * PALM,
		s: w.s + (t.s - w.s) * PALM,
		u: w.u + (t.u - w.u) * PALM,
	};
	let Z: V3 = { f: 0, s: 0, u: 1 };
	if (h.piece === "bottle") {
		const m = mouthOf(body, sk.head);
		const to = { f: m.f - grip.f, s: m.s - grip.s, u: m.u - grip.u };
		const d = Math.hypot(to.f, to.s, to.u) || 1;
		const k = Math.min(1, Math.max(0, (TIP_FROM - d) / (TIP_FROM - TIP_BY)));
		const e = k * k * (3 - 2 * k);
		Z = norm({
			f: (to.f / d) * e,
			s: (to.s / d) * e,
			u: 1 - e + (to.u / d) * e,
		});
	} else if (st.anim === "benchUpTowel") {
		// (Swung the other way from his hand as it goes out to his side and
		// back: its fist end that way, its foot out the other.)
		const a = ((SWING_OUT * Math.PI) / 180) * towelSwing(st.phase);
		const side = st.mirror ? 1 : -1;
		Z = { f: 0, s: side * Math.sin(a), u: Math.cos(a) };
	}
	// Its forward his, as near as it can be square to its up.
	const dot = Z.f;
	let X = { f: 1 - Z.f * dot, s: -Z.s * dot, u: -Z.u * dot };
	if (Math.hypot(X.f, X.s, X.u) < 1e-3) {
		X = { f: 0, s: 1, u: 0 };
	}
	X = norm(X);
	out[o] = st.x;
	out[o + 1] = st.y;
	out[o + 2] = st.z;
	out[o + 3] = st.yaw;
	out[o + 4] = grip.f;
	out[o + 5] = grip.s;
	out[o + 6] = grip.u;
	out[o + 7] = color[0];
	out[o + 8] = X.f;
	out[o + 9] = X.s;
	out[o + 10] = X.u;
	out[o + 11] = color[1];
	out[o + 12] = Z.f;
	out[o + 13] = Z.s;
	out[o + 14] = Z.u;
	out[o + 15] = color[2];
	return h.piece;
};

// HOW HIS HANDS ARE HELD (see sculpt.ts gripFor): round his bottle or his
// towel, the hand it is in; a fist pumped, fists rolled for a travel; a
// finger out at the man who did it; three fingers up for a three; a hand
// open, slapping the next man's; and sat watching or with them on his
// head, at rest - not spread. (Undefined: as anybody's.)
const FISTS = new Set<string>(["benchFist", "benchUpFist", "benchTravel"]);
const POINTING = new Set<string>(["benchPoint", "benchUpPoint"]);
const THREES = new Set<string>(["benchThree", "benchUpThree"]);
// (Both hands up with it.)
const BOTH = new Set<string>(["benchUpThree"]);
const AT_REST = new Set<string>([
	...BENCH_WATCHING,
	"benchHead",
	"benchDrop",
	"benchStretch",
	"benchWipe",
	"benchDrink",
	"benchTowel",
	"benchUpHead",
]);
export const benchGrip = (
	st: Pick<PlayerState, "anim" | "phase" | "mirror">,
	which: "R" | "L",
): HandGrip | undefined => {
	// (His right does it - his left, the other way round.)
	const own = which === (st.mirror ? "L" : "R");
	const h = IN_HAND[st.anim];
	if (h && own && st.phase >= h.from && st.phase <= h.to) {
		return "fist";
	}
	if (FISTS.has(st.anim)) {
		return "fist";
	}
	// (His hand open for the other man's, slapping it.)
	if (st.anim === "benchUpFive") {
		return own ? "open" : "relaxed";
	}
	if (POINTING.has(st.anim) && own) {
		return "point";
	}
	if (THREES.has(st.anim) && (own || BOTH.has(st.anim))) {
		return "three";
	}
	return AT_REST.has(st.anim) ? "relaxed" : undefined;
};

// HIS PALM TURNED OUT TO THE NEXT MAN'S, slapping it (see poses.ts
// benchUpFive): how far (0 to 1) - his hand that does it, as it comes up to
// it and away again.
const PALM_OUT = [0.24, 0.4, 0.66, 0.82] as const;
export const benchPalmOut = (
	st: Pick<PlayerState, "anim" | "phase" | "mirror">,
	which: "R" | "L",
): number => {
	if (st.anim !== "benchUpFive" || which !== (st.mirror ? "L" : "R")) {
		return 0;
	}
	const [a, b, c, d] = PALM_OUT;
	const x = Math.min(
		Math.max(0, (st.phase - a) / (b - a)),
		Math.max(0, (d - st.phase) / (d - c)),
		1,
	);
	return x * x * (3 - 2 * x);
};
