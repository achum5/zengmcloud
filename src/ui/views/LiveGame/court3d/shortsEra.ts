import type { ShortsLength } from "../../../../common/playerGear.ts";

// HOW LONG THE SHORTS WERE, season by season: where their hem comes down
// to, of the way from his hip to his knee - mid-thigh and loose in the
// forties and fifties, short and tight from the seventies to the late
// eighties, longer from the early nineties, baggy to the knee through the
// two-thousands, back up a little above it since. Between two of these the
// way from one to the next. (A player's own, as far ahead of the season or
// behind it as he is, or as picked for him: see SHORTS_LAG, SHORTS_HEM.)

// [season (the year it ends), hem]
const ERAS: readonly (readonly [number, number])[] = [
	[1950, 0.62],
	[1962, 0.58],
	[1970, 0.5],
	[1976, 0.42],
	[1987, 0.42],
	[1991, 0.58],
	[1995, 0.8],
	[1999, 0.96],
	[2009, 0.96],
	[2015, 0.9],
	[2020, 0.84],
];

// Today's: the length the body is built with (see sculpt.ts, meshBody.ts).
export const HEM_TODAY = 0.84;

export const shortsHemFor = (season: number | undefined): number => {
	if (season === undefined || !Number.isFinite(season)) {
		return HEM_TODAY;
	}
	const first = ERAS[0]!;
	if (season <= first[0]) {
		return first[1];
	}
	for (let i = 1; i < ERAS.length; i++) {
		const [y1, h1] = ERAS[i]!;
		if (season <= y1) {
			const [y0, h0] = ERAS[i - 1]!;
			return h0 + ((h1 - h0) * (season - y0)) / (y1 - y0);
		}
	}
	return ERAS.at(-1)![1];
};

// WHAT IS PRINTED ON THEM, AT ANY LENGTH. A team's picture (see kitArt.ts)
// is of shorts as long as today's. Shorter ones are made with less cloth, not
// smaller print: the bands round their hem, the logo by it and their
// waistband are as big as on any, and what is missing is missing from
// between them - longer ones, more of it there. (Till 2026-12-28 the whole
// picture was squeezed or stretched to fit: a round logo was flat in every
// season of the eighties.)
//
// `up` is how far up from their hem a point is and `length` how long they
// are, waistband and all, both of today's length; out, how far up the
// picture it is (0 its foot, 1 its top).
const PRINT_FOOT = 0.33;
const PRINT_WAIST = 0.1;
export const shortsPrintUp = (up: number, length: number): number => {
	if (up <= PRINT_FOOT) {
		return Math.max(0, up);
	}
	const waist = length - PRINT_WAIST;
	if (up >= waist) {
		return Math.min(1, 1 - (length - up));
	}
	// (From the one to the other with no kink at either end.)
	const wide = waist - PRINT_FOOT;
	const t = (up - PRINT_FOOT) / wide;
	const rise = 1 - PRINT_WAIST - PRINT_FOOT;
	return (
		PRINT_FOOT +
		wide * (t * (1 - t) * (1 - t) - t * t * (1 - t)) +
		rise * t * t * (3 - 2 * t)
	);
};

// How loose the leg of his shorts is at its hem, for a hem this long (1:
// today's) - the short shorts tight round his thigh, the long ones baggy.
export const shortsFlareFor = (hem: number): number =>
	hem <= 0.5
		? 0.82
		: hem <= HEM_TODAY
			? 0.82 + (0.18 * (hem - 0.5)) / (HEM_TODAY - 0.5)
			: 1 + (hem - HEM_TODAY);

// THE LENGTHS TO PICK FOR A PLAYER (see common/playerGear.ts
// SHORTS_LENGTHS): short, as in the seventies and eighties; to mid-thigh, as
// in the sixties and the early nineties; just above the knee, today's; to
// the knee, as in the 2000s.
export const SHORTS_HEM = {
	short: 0.42,
	mid: 0.6,
	above: HEM_TODAY,
	knee: 0.96,
} as const satisfies Record<ShortsLength, number>;

// HOW FAR AHEAD OF THE FASHION, OR BEHIND IT, A PLAYER IS. As the length
// changed some wore the new one years before the rest - one star's longer
// shorts from 1984-85 - and some kept the old one years after, one guard's
// short ones into the 2000s: [years ahead (+) or behind (-), of a hundred
// players how many]. In the years it stood still, all of them the same.
// (From the record, not yet counted from film.)
export const SHORTS_LAG: readonly (readonly [number, number])[] = [
	[4, 0.07],
	[2, 0.15],
	[0, 0.56],
	[-2, 0.15],
	[-4, 0.07],
];

const lagOf = (r: number): number => {
	let sum = 0;
	for (const [years, share] of SHORTS_LAG) {
		sum += share;
		if (r < sum) {
			return years;
		}
	}
	return 0;
};

// His shorts that season, `r` (0 - 1, a trait of his) placing him ahead of
// it or behind - to a hundredth, the step the body is made again at (see
// meshBody.ts localFor).
export const shortsHemOf = (r: number, season: number | undefined): number =>
	season === undefined || !Number.isFinite(season)
		? shortsHemFor(season)
		: Math.round(shortsHemFor(season + lagOf(r)) * 100) / 100;

// The length to pick nearest a hem.
export const nearestLength = (hem: number): ShortsLength => {
	let best: ShortsLength = "above";
	for (const [length, at] of Object.entries(SHORTS_HEM) as [
		ShortsLength,
		number,
	][]) {
		if (Math.abs(at - hem) < Math.abs(SHORTS_HEM[best] - hem)) {
			best = length;
		}
	}
	return best;
};

// Whether anybody wore shorts that long that season (the Gear form says so
// of a pick nobody did): the length nearest what somebody - ahead of the
// season, behind it or with it - wore.
export const shortsWorn = (
	length: ShortsLength,
	season: number | undefined,
): boolean => {
	if (season === undefined || !Number.isFinite(season)) {
		return nearestLength(shortsHemFor(season)) === length;
	}
	return SHORTS_LAG.some(
		([years]) => nearestLength(shortsHemFor(season + years)) === length,
	);
};
