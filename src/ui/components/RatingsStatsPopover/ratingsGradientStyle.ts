import { useLevelSide } from "../Controller/LevelSwitch.tsx";
import { getCoarseRules } from "../../util/coarseLevel.ts";
import { gradientStyleFactory } from "../../util/gradientStyleFactory.ts";
import { local } from "../../util/local.ts";
import {
	atAnyLevel,
	coarseAtLevel,
	exemptFromCoarseRatings,
	prospectRatingsSeason,
	ratingsRowLevel,
	type RatingsLevel,
	revealedSeason,
} from "../../../common/coarsenRating.ts";
import {
	ratingsColorThresholds,
	type RatingsColorThresholds,
} from "../../../common/ratingsColorScale.ts";

const gradients = new Map<
	RatingsColorThresholds,
	ReturnType<typeof gradientStyleFactory>
>();
const gradientFor = (thresholds: RatingsColorThresholds) => {
	let gradient = gradients.get(thresholds);
	if (!gradient) {
		gradient = gradientStyleFactory(...thresholds);
		gradients.set(thresholds, gradient);
	}
	return gradient;
};

// Are the ratings on screen for this player coarse (floored to the tens digit)?
// Not simply "is coarse mode on": a draft class can be exempt from it, and
// colouring true 0-100 ratings on the 0-10 scale would paint every one of them
// bright green.
//
// The exemption is per SEASON as well as per player, so this has to be asked
// about the row being drawn: a player's draft-class year stays exact after he's
// drafted, while the seasons that follow are coarsened.
export const ratingsAreCoarse = (
	tid?: number,
	// The row's season and the player's draft year. Both are needed to tell a
	// prospect-era row from a later one; omitting them just falls back to the
	// per-player answer.
	season?: number,
	draftYear?: number,
	// The season his pro rows start at, if he went to a school (the rows
	// before are college rows, coarse or not by the league's level setting).
	proFrom?: number,
	// The last season of his this device was shown exact on its own team (the
	// worker's revealedThrough): those rows stay exact.
	revealed?: number,
): boolean => {
	const { hideRatingsOnesDigit } = local.getState();
	const rules = getCoarseRules();
	return (
		hideRatingsOnesDigit &&
		coarseAtLevel(rules.level, ratingsRowLevel(tid, season, proFrom)) &&
		!exemptFromCoarseRatings(tid, atAnyLevel(rules)) &&
		!prospectRatingsSeason(draftYear, season, rules.exceptProspects) &&
		!revealedSeason(season, revealed)
	);
};

// Colors a rating on the usual 0-100 gradient. Coarse values are 0-10, so scale
// them back to the middle of their decile (5 -> 55) before coloring - otherwise
// every rating would fall below the low threshold and show up uniformly red.
//
// On the college side (`level`, from useRatingsColorLevel) ratings are coloured
// against college players, rating by rating (`key`, "ovr", "spd"...):
// common/ratingsColorScale.ts.
export const ratingsGradientStyle = (
	rating: number,
	coarse?: boolean,
	level?: RatingsLevel,
	key?: string,
) => {
	const isCoarse = coarse ?? ratingsAreCoarse();
	return gradientFor(ratingsColorThresholds(level, key))(
		isCoarse ? rating * 10 + 5 : rating,
	);
};

// The green/red scale follows the Pro/College switch, not the player or the
// row: every rating on the pro side is on the pro scale (a college prospect's
// too), every rating on the college side on the college scale (a pro's old
// school seasons, or his pro seasons, alike). Pro without the college level.
export const useRatingsColorLevel = (): RatingsLevel =>
	useLevelSide() === "college" ? "college" : "pro";
