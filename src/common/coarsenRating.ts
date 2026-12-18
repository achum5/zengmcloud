// The "hide ratings ones digit" display mode shows a rating as its tens digit
// only, so 56 reads as 5 out of 10.
//
// Coarsen at the point of DISPLAY, never before a calculation: a team overall
// built from 0-10 inputs is meaningless, and ranking players by a number with a
// tenth of the resolution makes any ordering a coin flip among everyone in the
// same decade. A view that both computes with ratings and shows them should
// fetch the true ones (`coarsenRatings: false`), do its arithmetic, and run the
// output through `coarsenPlayerForDisplay` on the way to the UI.
export const coarsenRating = (value: number): number => Math.floor(value / 10);

// Tids that mean "hasn't been drafted yet". The prospect exemption is about
// scouting a draft class, so it ends the moment a player lands on a roster.
const UNDRAFTED_TIDS = new Set([-2, -4, -5]);

// PLAYER.RETIRED. Written out rather than imported because this module is
// shared by both threads and constants.ts pulls in a good deal more than a
// number's worth of code.
const RETIRED_TID = -3;

// Which level(s) a league with the college level shows coarse: pro players,
// college players, or both. A league without it is all pro, so "both".
export type CoarseRatingsLevel = "both" | "pro" | "college";
export type RatingsLevel = "pro" | "college";
export const shownCoarseLevel = (
	collegeLevel: boolean | undefined,
	level: CoarseRatingsLevel | undefined,
): CoarseRatingsLevel => (collegeLevel ? (level ?? "both") : "both");
export const coarseAtLevel = (
	level: CoarseRatingsLevel,
	at: RatingsLevel,
): boolean => level === "both" || level === at;

// common/college.ts's SCHOOL_TID_OFFSET and PLAYER.COLLEGE, written out for
// the same reason as RETIRED_TID.
const SCHOOL_TID_OFFSET = 100000;
const COLLEGE_TID = -9;
export const tidRatingsLevel = (tid: number | undefined): RatingsLevel =>
	tid !== undefined && (tid === COLLEGE_TID || tid >= SCHOOL_TID_OFFSET)
		? "college"
		: "pro";

// The season a college-level player's pro rows start at (his draft row, as a
// prospect's): rows before it are his school seasons. undefined for a player
// who never went to a school.
export const proRatingsFrom = (p: {
	school?: unknown;
	draft: { year: number };
}): number | undefined => (p.school ? p.draft.year : undefined);

// The level one of his ratings rows is at.
export const ratingsRowLevel = (
	tid: number | undefined,
	season: number | undefined,
	proFrom: number | undefined,
): RatingsLevel =>
	tidRatingsLevel(tid) === "college" ||
	(proFrom !== undefined && season !== undefined && season < proFrom)
		? "college"
		: "pro";

// Is this player spared the coarse display RIGHT NOW?
//
// Two ways in. An undrafted prospect, when the "prospects exempt" option is on -
// that one is about the scouting report you were shown before the draft, and it
// ends the moment he lands on a roster.
//
// And a RETIRED player, everywhere he shows up - his own page, an old team's
// roster, the Hall of Fame, any list. A closed career is a record rather than a
// scouting report: nothing is left to decide about him, so there is nothing to
// hide. In a list he shares a column with active players' tens digits, so a
// table marks his row exempt (DataTable's `coarseExempt`) and sorts it by the
// decade it would have shown, the way it already does a prospect's.
//
// And a player at a level the league doesn't show coarse (pro only, or college
// only), by where he is now.
export const exemptFromCoarseRatings = (
	tid: number | undefined,
	exceptProspects: boolean,
	level: CoarseRatingsLevel,
): boolean => {
	if (tid === undefined) {
		return false;
	}
	if (tid === RETIRED_TID) {
		return true;
	}
	if (!coarseAtLevel(level, tidRatingsLevel(tid))) {
		return true;
	}
	return exceptProspects && UNDRAFTED_TIDS.has(tid);
};

// Does it spare one SEASON of a player's history? The exemption is really about
// the scouting report you were shown while he was in a draft class, and that
// report doesn't stop having been true the day he's drafted - so his prospect
// seasons stay exact forever while everything from his first roster season on
// is coarsened as usual.
//
// Any ratings row up to and including the draft year is a prospect season: a
// multi-year draft class develops its players each preseason, and those rows
// all sit below the year they go in the draft.
export const prospectRatingsSeason = (
	draftYear: number | undefined,
	season: number | undefined,
	exceptProspects: boolean,
): boolean =>
	exceptProspects &&
	draftYear !== undefined &&
	season !== undefined &&
	season <= draftYear;

// One column of a side-by-side comparison: would it read EXACT on its own?
//
// A comparison page shows several players at once, so it has to carry ONE
// scale - 53 next to 6 is two scales in one table, and the 6 means 60-69. The
// page stays exact only when every column qualifies on its own; the moment
// one doesn't, every column is coarsened to match it.
//
// Exact-on-its-own means the number is a settled record rather than a live
// question: a RETIRED player's career (nothing left to decide about him), an
// undrafted prospect (the scouting report), or a drafted player shown at a
// prospect season (that same report, after the fact). An active player's pro
// season - or his career, which contains pro seasons - is exactly what the
// coarse mode exists to hide.
//
// A season at a level the league doesn't show coarse is exact too; a career
// is exact only if every level in it is.
export const comparisonEntryExact = (
	tid: number | undefined,
	draftYear: number | undefined,
	season: number | "career",
	exceptProspects: boolean,
	level: CoarseRatingsLevel,
	proFrom?: number,
): boolean =>
	exemptFromCoarseRatings(tid, exceptProspects, "both") ||
	(season === "career"
		? careerLevels(tid, proFrom).every((at) => !coarseAtLevel(level, at))
		: !coarseAtLevel(level, ratingsRowLevel(tid, season, proFrom)) ||
			prospectRatingsSeason(draftYear, season, exceptProspects));

const careerLevels = (
	tid: number | undefined,
	proFrom: number | undefined,
): RatingsLevel[] =>
	tidRatingsLevel(tid) === "college"
		? ["college"]
		: proFrom !== undefined
			? ["college", "pro"]
			: ["pro"];

// The change to show alongside a coarsened rating. It has to be the difference
// of the two DISPLAYED values, or a 56 -> 58 bump reads as "5 (+2)".
export const coarsenRatingChange = (current: number, change: number): number =>
	coarsenRating(current) - coarsenRating(current - change);

// An injury's ovr or pot drop as the coarse mode shows it: how far the tens
// digit fell, from `before` (the rating going into the injury) to `after`. A
// loss that stayed inside the decade reads "-" - it happened, but any number
// would give away the ones digit.
export const coarsenRatingDrop = (
	before: number,
	after: number,
): number | "-" => {
	const shown = coarsenRating(before) - coarsenRating(after);
	return shown === 0 && after < before ? "-" : shown;
};

// Put a rating onto the scale a row is being SHOWN on, so two rows can be
// compared without subtracting across scales.
//
// This exists for the prospect boundary. With prospects exempt, a player's
// draft-year row stays exact (68) while his rookie row is floored to the tens
// digit (7) - so "how much did he prog" cannot be `7 - 68`. Both sides go
// through the same transform instead, and the answer is what everyone else's
// answer is: what the tens digit did across the year flip.
//
// Returns undefined only for the one direction that can't be recovered -
// asking for an exact value from one already floored. (Prospect rows precede
// pro rows, so it doesn't arise going forwards in time.)
export const onShownScale = (
	value: number,
	valueIsCoarse: boolean,
	shownCoarse: boolean,
): number | undefined => {
	if (valueIsCoarse === shownCoarse) {
		return value;
	}
	return shownCoarse ? coarsenRating(value) : undefined;
};

// ovrs/pots are per-position maps ({ C: 55, PG: 41 }), not plain numbers, so a
// bare typeof check walks straight past them and they reach the screen at full
// resolution (the Depth chart and the ratings CSV both read them). Anything that
// isn't a number is returned untouched.
export const coarsenRatingValue = (value: unknown): unknown => {
	if (typeof value === "number") {
		return coarsenRating(value);
	}
	if (value && typeof value === "object" && !Array.isArray(value)) {
		const out: Record<string, unknown> = {};
		for (const [key, inner] of Object.entries(value)) {
			out[key] = typeof inner === "number" ? coarsenRating(inner) : inner;
		}
		return out;
	}
	return value;
};

// DataTable column keys whose values have been through coarsenRating, so a
// whole decade of players shows the same number. Sorting on one of these is a
// ten-way tie, and whatever breaks the tie is a ranking of the hidden ones
// digit - see the scramble in DataTable's processRows.
// An injury's ovr/pot DROP is not here: a drop is a difference, not a rating,
// so flooring an exempt row's exact drop to a "decade" would be wrong. Every
// page that shows one coarsens it with coarsenRatingDrop before it reaches
// the table.
const COARSENED_RATING_COLS = new Set([
	"Ovr",
	"Pot",
	"Peak Ovr",
	"Rookie Ovr",
	// Year-over-year ovr change, coarsened as a difference of displayed values.
	"Prog",
]);

export const isCoarsenedRatingCol = (key: string | undefined): boolean =>
	key !== undefined &&
	// Individual ratings ("rating:hgt"), and the per-position overalls the
	// non-basketball sports show ("pos:C").
	(key.startsWith("rating:") ||
		key.startsWith("pos:") ||
		COARSENED_RATING_COLS.has(key));

// Rating attrs that are NOT 0-100 ratings and must be left alone (ages, seasons,
// ids). String/array/object attrs are skipped by the typeof check instead.
export const NO_COARSEN_RATINGS = new Set([
	"season",
	"age",
	"tid",
	"fuzz",
	"injuryIndex",
	"dovr",
	"dpot",
	"dovrOpening",
	"dpotOpening",
]);

// Year-over-year changes, and the rating each one is a change in.
const CHANGE_OF: Record<string, string> = {
	dovr: "ovr",
	dpot: "pot",
	dovrOpening: "ovr",
	dpotOpening: "pot",
};

// One ratings row, coarsened for display. Returns a copy.
export const coarsenRatingsRow = <T extends Record<string, any>>(
	row: T,
	ratings: readonly string[],
): T => {
	const out: Record<string, any> = { ...row };
	for (const attr of ratings) {
		const base = CHANGE_OF[attr];
		if (base !== undefined) {
			if (typeof row[attr] === "number" && typeof row[base] === "number") {
				out[attr] = coarsenRatingChange(row[base], row[attr]);
			}
		} else if (!NO_COARSEN_RATINGS.has(attr)) {
			out[attr] = coarsenRatingValue(row[attr]);
		}
	}
	return out as T;
};

// A player.formatAll row coarsened for display: its ratings (one season or all of
// them) and the draft-day ovr/pot that sits on the `draft` attr.
export const coarsenPlayerForDisplay = <T extends Record<string, any>>(
	p: T,
	ratings: readonly string[],
	// The "prospects exempt" option. Requires `tid` to have been requested -
	// which a retired player's exemption needs as well.
	exceptProspects: boolean,
	// The level(s) shown coarse, by where he is now (tid).
	level: CoarseRatingsLevel,
): T => {
	if (exemptFromCoarseRatings(p.tid, exceptProspects, level)) {
		return p;
	}
	const out: Record<string, any> = { ...p };

	if (Array.isArray(p.ratings)) {
		out.ratings = p.ratings.map((row: any) => coarsenRatingsRow(row, ratings));
	} else if (p.ratings) {
		out.ratings = coarsenRatingsRow(p.ratings, ratings);
	}

	// Draft-day ovr/pot IS the prospect scouting report - the number you were
	// shown while he was in the class - so the prospects exemption covers it for
	// good, exactly like his prospect ratings rows.
	if (p.draft && !exceptProspects) {
		const draft: Record<string, any> = { ...p.draft };
		for (const attr of ["ovr", "pot"]) {
			if (typeof draft[attr] === "number") {
				draft[attr] = coarsenRating(draft[attr]);
			}
		}
		out.draft = draft;
	}

	return out as T;
};
