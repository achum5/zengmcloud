import { samePow } from "./sameMath.ts";

// WHAT HE WEIGHS, AND HOW THICK THAT MAKES HIM. A man is as much flesh as he
// weighs: he has so much of him for each pound, and his bones are as
// long as his height has them, so how thick he is follows - whatever he weighs
// has to be on him somewhere. So his thickness is worked out from that (see
// stoutOf), never from a table of builds: a guard of 6'1" and 175 pounds and
// a center of 7'0" and 280 each have on them, drawn, what they weigh.
//
// (Until 2027-01-02 it went up with his body mass index, and how much of him
// there is with the square of that: a light man was drawn 25 pounds too light, the
// heaviest 15 too heavy, and a tall one thicker for nothing but his height.)

// The man he is measured by: as the mesh of him is made (see meshBody.ts).
export const MADE_HGT = 78;
export const MADE_WEIGHT = 215;

// What his weight is made of (see poses.ts Physique): how much more or less of
// it, of what a man as thick has, there is across his shoulders, his hips and so
// on - and what there is more of in one place is less all over: he weighs what
// he weighs. `m`: how strong he is, `a`: how quick and springy, -.5 to .5 each.
export type Shares = {
	shoulder: number;
	hip: number;
	depth: number;
	thigh: number;
	calf: number;
	upper: number;
	fore: number;
};
export const sharesOf = (m: number, a: number): Shares => ({
	shoulder: 1 + 0.17 * m,
	hip: 1 - 0.06 * m,
	depth: 1 + 0.18 * m,
	thigh: 1 + 0.19 * m + 0.05 * a,
	calf: 1 + 0.12 * m + 0.07 * a,
	upper: 1 + 0.34 * m,
	fore: 1 + 0.12 * m,
});
// (How thick his middle is for his chest. A heavy man's most of all: his
// weight is there, or it is not.)
export const bellyOf = (g: number, m: number, a: number): number =>
	1 - 0.2 * m - 0.08 * a - 0.5 * Math.max(0, g - 1) * m;

// HIS BUILD ON THE MESH: how much thicker than made each piece of him is.
export type Rounds = {
	hip: number;
	waist: number;
	chest: number;
	thigh: number;
	calf: number;
	upper: number;
	fore: number;
};
export const newRounds = (): Rounds => ({
	hip: 1,
	waist: 1,
	chest: 1,
	thigh: 1,
	calf: 1,
	upper: 1,
	fore: 1,
});
// How much of what is made of his middle for his chest his waist takes, and
// how much more or less chest his muscle gives him than his weight does, most
// to least.
const TRUNK_BUILD = { waist: 0.7, chest: 0.2 } as const;
// A heavy man's forearms and calves are not as much thicker than a light
// man's as his chest and thighs are - bone and tendon, by the wrist and the
// ankle - so theirs go up by this power of it.
const LOWER_BUILD = 0.65;
// (Nor his hips and thighs quite: his weight is in his chest and shoulders
// first.)
const HIP_BUILD = 0.8;
// (`girth` and the rest: across his shoulders, his hips and so on, 1 as made.
// Into `out`: asked for every time he is posed.)
export const roundsInto = (
	out: Rounds,
	girth: number,
	hip: number,
	thigh: number,
	calf: number,
	upper: number,
	fore: number,
	belly: number,
	m: number,
): Rounds => {
	out.hip = samePow(hip, HIP_BUILD);
	out.waist = girth * (1 + (belly - 1) * TRUNK_BUILD.waist);
	out.chest = girth * (1 + TRUNK_BUILD.chest * m);
	// (Accentuate the taper above knees and elbows for stronger builds. Only
	// the mesh changes: joint positions, reach and hand size as they are.)
	out.thigh = samePow(thigh, HIP_BUILD) * (1 + 0.06 * m);
	out.calf = samePow(calf, LOWER_BUILD);
	out.upper = upper;
	out.fore = samePow(fore, LOWER_BUILD);
	return out;
};

// HOW MUCH OF HIM THERE IS. What each piece of him is of all of him, as made
// (95.6 liters, in his shoes): found by filling the finished mesh, each
// piece of it a little thicker in turn. What no thickness changes - his head,
// his hands, his feet in their shoes - and the core of his trunk, as wide as
// his shoulders' and hips' joints are apart.
const OF_HIM = {
	hip: 0.0696,
	low: 0.0673,
	waist: 0.09,
	high: 0.0753,
	chest: 0.0516,
	thigh: 0.2104,
	calf: 0.0925,
	upper: 0.0453,
	fore: 0.0335,
	core: 0.1465,
} as const;
const SAME = 1 - Object.values(OF_HIM).reduce((sum, x) => sum + x, 0);
const sq = (x: number) => x * x;
const sizeOf = (r: Rounds, girth: number): number =>
	OF_HIM.hip * sq(r.hip) +
	OF_HIM.low * sq((r.hip + r.waist) / 2) +
	OF_HIM.waist * sq(r.waist) +
	OF_HIM.high * sq((r.waist + r.chest) / 2) +
	OF_HIM.chest * sq(r.chest) +
	OF_HIM.thigh * sq(r.thigh) +
	OF_HIM.calf * sq(r.calf) +
	OF_HIM.upper * sq(r.upper) +
	OF_HIM.fore * sq(r.fore) +
	OF_HIM.core * sq(girth) +
	SAME;
// (Of all of him as made, his shoes: as big as he is tall, whatever he weighs.)
const SHOES = 0.02;
// (Nobody is thinner or thicker than this.)
const STOUT = [0.72, 1.5] as const;
const made = newRounds();
// How thick he is for his height: 1 as made.
export const stoutOf = (hgt: number, weight: number, m = 0, a = 0): number => {
	const tall = hgt / MADE_HGT;
	const wants =
		((weight / MADE_WEIGHT) * (1 - SHOES)) / (tall * tall * tall) + SHOES;
	const s = sharesOf(m, a);
	const size = (g: number) =>
		sizeOf(
			roundsInto(
				made,
				g * s.shoulder,
				g * s.hip,
				g * s.thigh,
				g * s.calf,
				g * s.upper,
				g * s.fore,
				bellyOf(g, m, a),
				m,
			),
			g * s.shoulder,
		);
	// (It goes up all the way: halved down on, as close as it is ever drawn.)
	let [low, high]: [number, number] = [...STOUT];
	for (let i = 0; i < 14; i++) {
		const g = (low + high) / 2;
		if (size(g) < wants) {
			low = g;
		} else {
			high = g;
		}
	}
	return (low + high) / 2;
};
