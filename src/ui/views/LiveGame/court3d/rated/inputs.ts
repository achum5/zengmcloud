import type { CourtRatings, RatingKey } from "../ratings.ts";

// WHAT THE LEARNED ENGINE'S NETS SEE OF A MAN'S RATINGS (see README.md).
// The nets were fitted on NBA tracking with each real player's own ratings
// for that season beside him, so how a man with the ball, a shooter, a big
// moves and is played reads off what he is rated. Each rating as so many
// league spreads off the league's mean (both shipped with the weights,
// `mu`/`sd`, in `keys` order), then a 1 - or all zeros for a man the game
// has no ratings for (an old replay, the tests), whom the nets play as the
// league's ordinary man, as they were taught to (a tenth of the men in
// fitting had theirs hidden).
export const ratedInputs = (
	r: CourtRatings | undefined,
	keys: readonly string[],
	mu: readonly number[],
	sd: readonly number[],
): number[] => {
	const out = new Array<number>(keys.length + 1).fill(0);
	if (!r) {
		return out;
	}
	let n = 0;
	for (const [k, key] of keys.entries()) {
		const v = r[key as RatingKey];
		if (typeof v === "number" && Number.isFinite(v)) {
			out[k] = (v - mu[k]!) / sd[k]!;
			n += 1;
		}
	}
	if (n === 0) {
		return out;
	}
	out[keys.length] = 1;
	return out;
};
