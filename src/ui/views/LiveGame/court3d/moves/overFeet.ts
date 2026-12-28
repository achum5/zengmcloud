// HIS WEIGHT OVER HIS FEET. The floor can only push at a man where his feet are. So
// where all the weight of him is - trunk, head, arms and legs - says whether he is
// stood there or on his way over: behind his heels he is falling back, whatever his
// face and his arms are doing. A pose put together of what a camera makes of a man's
// hips, knees and back, each a degree or two off, has it anywhere.
//
// Seen from his side, that is all this is: how far ahead of his ankles his weight is in
// a pose, and what brings it over the middle of his feet - his feet further back or on
// under him, his chest over the other way with it.
//
// Plain arithmetic, the same to the bit on every device.

import { sameCos, sameSin } from "../sameMath.ts";

const RAD = Math.PI / 180;

// A man six and a half feet tall: his bones (feet; his shoulders and the middle of his
// head from his hips), how much of him each part is, and how far along it the middle of
// that is (de Leva's men, 1996).
const THIGH = 1.571;
const SHIN = 1.503;
const SHOULDERS = 1.6;
const HEAD = 2.35;
const UPPER = 1.06;
const FORE = 0.873;
const HAND = 0.2;
const SOLE = 0.25;
const OF = {
	head: 0.0694,
	trunk: 0.4346,
	upper: 0.0271,
	fore: 0.0162,
	hand: 0.0061,
	thigh: 0.1416,
	shin: 0.0433,
	foot: 0.0137,
} as const;
const AT = { trunk: 0.5, upper: 0.577, fore: 0.457, thigh: 0.41, shin: 0.446 };

// (Degrees: his trunk's, on over his hips; each thigh's, on from straight down, and how
// bent the knee under it is. And how far ahead his upper arms and his forearms point,
// of all their length.)
export type Stood = {
	lean: number;
	legs: readonly (readonly [hip: number, knee: number])[];
	arms: readonly (readonly [up: number, fore: number])[];
};

// How far ahead of the middle of his ankles his weight is, feet.
export const weightAhead = ({ lean, legs, arms }: Stood): number => {
	const over = sameSin(lean * RAD);
	let at = OF.trunk * AT.trunk * SHOULDERS * over + OF.head * HEAD * over;
	for (const [up, fore] of arms) {
		const elbow = SHOULDERS * over + UPPER * up;
		at +=
			OF.upper * (SHOULDERS * over + AT.upper * UPPER * up) +
			OF.fore * (elbow + AT.fore * FORE * fore) +
			OF.hand * (elbow + (FORE + HAND) * fore);
	}
	let ankles = 0;
	for (const [hip, bent] of legs) {
		const thigh = sameSin(hip * RAD);
		const shin = sameSin((hip - bent) * RAD);
		const ankle = THIGH * thigh + SHIN * shin;
		at +=
			OF.thigh * AT.thigh * THIGH * thigh +
			OF.shin * (THIGH * thigh + AT.shin * SHIN * shin) +
			OF.foot * (ankle + SOLE);
		ankles += ankle / legs.length;
	}
	return at - ankles;
};

// Stood on both feet his weight is this far ahead of his ankles: over the middle of his
// soles. (Men with markers on them, stood about, so worked out: .31.)
export const OVER_FEET = 0.3;

// WHAT BRINGS IT `on` FEET FURTHER ON, `chest` of that by his chest going on over his
// hips and the rest by his feet back under him: degrees more, his trunk's, and each
// thigh's (his knees as bent as they were).
export const broughtOver = (
	{ lean, legs }: Pick<Stood, "lean" | "legs">,
	on: number,
	chest: number,
): { lean: number; hips: number } => {
	const top =
		OF.trunk * AT.trunk * SHOULDERS +
		OF.head * HEAD +
		2 * (OF.upper + OF.fore + OF.hand) * SHOULDERS;
	// (How much further back his ankles are for each bit his legs are turned, less how
	// much of his weight his legs take back with them.)
	let feet = 0;
	for (const [hip, bent] of legs) {
		const thigh = THIGH * sameCos(hip * RAD);
		const shin = SHIN * sameCos((hip - bent) * RAD);
		feet +=
			(thigh + shin) / legs.length -
			(OF.thigh * AT.thigh * thigh +
				OF.shin * (thigh + AT.shin * shin) +
				OF.foot * (thigh + shin));
	}
	return {
		lean: (chest * on) / (top * sameCos(lean * RAD)) / RAD,
		hips: -((1 - chest) * on) / feet / RAD,
	};
};
