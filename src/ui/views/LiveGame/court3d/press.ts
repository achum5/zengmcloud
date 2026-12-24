// TWO BODIES UP AGAINST EACH OTHER, TOUCHING. A box-out, a man backing his
// man down, a screen run into, a driver and the man on his hip: each puts
// his weight on the other, so their bodies meet - a back on a chest, a hip
// on a thigh, a shoulder on a shoulder - and it is each of them leaning on
// the other that holds the both of them up. Where they stand the floor
// says, a foot and a half apart or so, middle to middle; stood upright
// there, the two were drawn with half a foot of air between them, nine
// times in ten (the probe, 12-22: touching 7% of the time they were that
// near), each leaning a few degrees at the air.
//
// So how far they lean is not picked: it is what it takes for the two to
// meet, as they are drawn. Each is tipped over his own feet - they stay
// where they are, his legs driving off them - toward the other till the
// two are up against each other, wherever that is first: hips, chests,
// shoulders - their heads, which would be first, gone by each other, each a
// little over to his own side. Further off, further over; right up on each
// other, hardly at all; and in each other, back off. Who does how much of
// it: the harder one is at it (see PUSH), the more he gives to it.
//
// A little further apart than a man leans on another (LEAN_ALL), they lean
// that far and reach the rest of the way (see handsOff.ts); by LEAN_NONE
// they are not up against each other at all.
//
// Worked out for a moment here, from the two bodies (see bodyShape.ts);
// which men, when, and eased from moment to moment: see evaluate.ts
// pressStep, pressAt.
import type { Torso } from "./bodyShape.ts";
import type { AnimName } from "./poses.ts";

// Degrees the two of them lean between them to meet: no more than LEAN_ALL
// - still that far where it would take LEAN_STILL - and none by LEAN_NONE.
const LEAN_ALL = 17;
const LEAN_STILL = 22;
const LEAN_NONE = 32;
// (Sunk into each other this much, feet, in all: flesh gives.)
const GIVE = 0.05;
// (Two heads this much of the two of them apart: hair, a nose.)
const HEADS = 1.15;

// HOW HARD HE IS AT IT, by what he is doing: his weight into another man
// for a spot on the floor. (Not named: only as two men stood up against
// each other are - see evaluate.ts.)
export const PUSH: Partial<Record<AnimName, number>> = {
	boxOut: 1,
	boxOutHigh: 1,
	boxOutWide: 1,
	fight: 1,
	post: 1,
	postUp: 1,
	postUpSeal: 1,
	postUpTarget: 1,
	bump: 1,
	getOver: 0.8,
	// (Set, and held there: the other man comes to him.)
	screen: 0.45,
	screenChest: 0.45,
	screenWide: 0.45,
};

// How far out from his middle a body goes at a height, along a level way
// (its own widths across and front to back there): the reach of an ellipse
// that way.
const at = new Float64Array(12);
// (As men lean on each other: a little wider than he is, and as deep front to
// back all the way up, a share of his build.)
const SLICE_WIDE = 1.08;
const SLICE_DP = 0.5;
const slice = (T: Torso, z: number, k: number) => {
	const u = Math.max(0, Math.min(1, (z - T.a.z) / (T.b.z - T.a.z || 1e-9)));
	const sx = T.sa[0] + (T.sb[0] - T.sa[0]) * u;
	const sy = T.sa[1] + (T.sb[1] - T.sa[1]) * u;
	const n = Math.hypot(sx, sy) || 1;
	at[k] = T.a.x + (T.b.x - T.a.x) * u;
	at[k + 1] = T.a.y + (T.b.y - T.a.y) * u;
	at[k + 2] = sx / n;
	at[k + 3] = sy / n;
	at[k + 4] = (T.wa + (T.wb - T.wa) * u) * SLICE_WIDE;
	at[k + 5] = T.dp * SLICE_DP + T.pad;
};
const reach = (k: number, dx: number, dy: number) => {
	const s = dx * at[k + 2]! + dy * at[k + 3]!;
	const f = dx * at[k + 3]! - dy * at[k + 2]!;
	return Math.hypot(s * at[k + 4]!, f * at[k + 5]!);
};
// (Looked at at this many heights, from the lower of the hips up to the
// lower of the shoulders.)
const SLICES = 6;
const RAD = Math.PI / 180;

// How far a point `z` up him goes level for a degree he is tipped over his
// feet, near enough.
const perDegree = (z: number) => Math.max(0.5, z) * RAD;

// How the two of them come together to be just up against each other:
// `along`, the degrees they tip between them along (ux, uy), the level way
// from A to B - under 0, how many apart; and `aside`, the degrees they tip
// across it between them, B that much along (uy, -ux) and A the other way,
// their heads gone by each other. Their heads as they are the most of the
// time two men's heads meet well before the rest of them does: no further
// aside than ASIDE_MOST, and where that is not enough, heads together is as
// near as they come. `way`: which side, 1 or -1, if their heads are as good
// as in line.
const ASIDE_MOST = 9;
const IN_LINE = 0.12;
export const degreesToMeet = (
	A: Torso,
	B: Torso,
	ux: number,
	uy: number,
	way: 1 | -1 = 1,
): { along: number; aside: number } => {
	const z0 = Math.min(A.a.z, B.a.z);
	const z1 = Math.min(A.b.z, B.b.z);
	// (Their bodies, B gone `by` degrees to the side of A.)
	const bodies = (by: number) => {
		let least = Infinity;
		for (let i = 0; i <= SLICES; i++) {
			const z = z0 + ((z1 - z0) * i) / SLICES;
			slice(A, z, 0);
			slice(B, z, 6);
			const x = at[6]! - at[0]!;
			const y = at[7]! - at[1]!;
			// (Off to the side of the way between them, two round bodies meet
			// that much later.)
			const off = x * uy - y * ux + by * perDegree(z);
			const wide = reach(0, ux, uy) + reach(6, ux, uy);
			const over = reach(0, uy, -ux) + reach(6, uy, -ux);
			const round = 1 - (off / over) ** 2;
			if (round <= 0) {
				continue;
			}
			least = Math.min(
				least,
				(x * ux + y * uy - wide * Math.sqrt(round) + GIVE) / perDegree(z),
			);
		}
		return least;
	};
	const along = bodies(0);
	// Their heads.
	const hx = B.h.x - A.h.x;
	const hy = B.h.y - A.h.y;
	const hz = B.h.z - A.h.z;
	const ahead = hx * ux + hy * uy;
	const off = hx * uy - hy * ux;
	const r = (A.hr + B.hr) * HEADS;
	const flat = r * r - hz * hz;
	const deg = perDegree((A.h.z + B.h.z) / 2);
	// (As near as they come along it, their heads that far to the side of
	// each other.)
	const heads = (by: number) => {
		const room = flat - by * by;
		return room > 0 ? (ahead - Math.sqrt(room)) / deg : Infinity;
	};
	if (heads(off) >= along) {
		return { along, aside: 0 };
	}
	const side = off + IN_LINE * way >= 0 ? 1 : -1;
	const left = ahead - along * deg;
	const aside =
		Math.min(
			ASIDE_MOST,
			Math.max(0, Math.sqrt(Math.max(0, flat - left * left)) - side * off) /
				deg,
		) * side;
	return { along: Math.min(bodies(aside), heads(off + aside * deg)), aside };
};

// How much of that they do.
export const leanOnto = (degrees: number): number => {
	if (degrees <= LEAN_ALL) {
		return degrees;
	}
	const k = Math.max(
		0,
		Math.min(1, (LEAN_NONE - degrees) / (LEAN_NONE - LEAN_STILL)),
	);
	return LEAN_ALL * k * k * (3 - 2 * k);
};
