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

// Who the coarse display spares, besides retired players: the league's two
// exemptions and this device's own team. One object, built in one place on each
// side (the worker's util/proCollege.ts coarseRules, the UI's
// util/coarseLevel.ts), so no page can ask the question with half the answer.
export type CoarseRules = {
	// The "Draft prospects exempt" option.
	exceptProspects: boolean;
	// The level(s) shown coarse, by where he is now ("both" where the page
	// decides the level itself: atAnyLevel).
	level: CoarseRatingsLevel;
	// Teams whose players are shown exact on this device (userExactTids).
	exactTids: readonly number[];
};

export const atAnyLevel = (rules: CoarseRules): CoarseRules => ({
	...rules,
	level: "both",
});

// The teams "Your team exempt" shows exact on THIS device: its own team, and
// the school it coaches. Only its own - in a cloud league userTids holds every
// league mate's team, and each of them sees their own.
//
// None when the league waits for the cloud and isn't connected to it. A clone,
// or the league opened offline, is where trades get tried out, and a player
// traded onto your team there must not show what he really is. None either
// while this device has put its own team back on the tens digit (for a
// screenshot), or when it has no team of its own (spectating).
export const userExactTids = (s: {
	exceptUserTeam: boolean;
	cloudOnly: boolean;
	connected: boolean;
	userTeamToo: boolean;
	spectator: boolean;
	userTid: number | undefined;
	userSid: number | undefined;
}): number[] => {
	if (!s.exceptUserTeam || s.userTeamToo || (s.cloudOnly && !s.connected)) {
		return [];
	}
	const tids: number[] = [];
	if (!s.spectator && s.userTid !== undefined) {
		tids.push(s.userTid);
	}
	if (s.userSid !== undefined) {
		tids.push(SCHOOL_TID_OFFSET + s.userSid);
	}
	return tids;
};

// Is this player spared the coarse display RIGHT NOW?
//
// An undrafted prospect, when the "prospects exempt" option is on - that one is
// about the scouting report you were shown before the draft, and it ends the
// moment he lands on a roster.
//
// A RETIRED player, everywhere he shows up - his own page, an old team's
// roster, the Hall of Fame, any list. A closed career is a record rather than a
// scouting report: nothing is left to decide about him, so there is nothing to
// hide. In a list he shares a column with active players' tens digits, so a
// table marks his row exempt (DataTable's `coarseExempt`) and sorts it by the
// decade it would have shown, the way it already does a prospect's.
//
// A player on this device's own team, under "Your team exempt" - all of him,
// his seasons elsewhere too, for as long as he's on it.
//
// And a player at a level the league doesn't show coarse (pro only, or college
// only), by where he is now.
export const exemptFromCoarseRatings = (
	tid: number | undefined,
	rules: CoarseRules,
): boolean => {
	if (tid === undefined) {
		return false;
	}
	if (tid === RETIRED_TID) {
		return true;
	}
	if (rules.exactTids.includes(tid)) {
		return true;
	}
	if (!coarseAtLevel(rules.level, tidRatingsLevel(tid))) {
		return true;
	}
	return rules.exceptProspects && UNDRAFTED_TIDS.has(tid);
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
// prospect season (that same report, after the fact) - or a player on this
// device's own team. An active player's pro season - or his career, which
// contains pro seasons - is exactly what the coarse mode exists to hide, so
// your own man next to anybody else's goes coarse with him.
//
// A season at a level the league doesn't show coarse is exact too; a career
// is exact only if every level in it is.
export const comparisonEntryExact = (
	tid: number | undefined,
	draftYear: number | undefined,
	season: number | "career",
	rules: CoarseRules,
	proFrom?: number,
): boolean =>
	exemptFromCoarseRatings(tid, atAnyLevel(rules)) ||
	(season === "career"
		? careerLevels(tid, proFrom).every((at) => !coarseAtLevel(rules.level, at))
		: !coarseAtLevel(rules.level, ratingsRowLevel(tid, season, proFrom)) ||
			prospectRatingsSeason(draftYear, season, rules.exceptProspects));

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
	// Power Rankings' team ratings.
	"Current",
	"Healthy",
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
]);

// Year-over-year changes, and the rating each one is a change in.
const CHANGE_OF: Record<string, string> = {
	dovr: "ovr",
	dpot: "pot",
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
	// Requires `tid` to have been requested: every exemption goes by it.
	rules: CoarseRules,
): T => {
	if (exemptFromCoarseRatings(p.tid, rules)) {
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
	if (p.draft && !rules.exceptProspects) {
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
