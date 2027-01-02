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
// exemptions and this device's own team (or every team a person runs, where the
// league shows those to everybody: userTeamsExact). One object, built in one place on each
// side (the worker's util/proCollege.ts coarseRules, the UI's
// util/coarseLevel.ts), so no page can ask the question with half the answer.
export type CoarseRules = {
	// The "Draft prospects exempt" option.
	exceptProspects: boolean;
	// The level(s) shown coarse, by where he is now ("both" where the page
	// decides the level itself: atAnyLevel).
	level: CoarseRatingsLevel;
	// Teams whose players are shown exact: on this device (userExactTids), or to
	// the whole league (userTeamsExact).
	exactTids: readonly number[];
};

export const atAnyLevel = (rules: CoarseRules): CoarseRules => ({
	...rules,
	level: "both",
});

// The teams "All user teams" shows exact to EVERYBODY in the league: every team
// a person runs (userTids: the ones picked in Multi Team Mode, each league
// mate's among them) and every school one coaches. A synced list, so each
// device has the same one, and a team is on it only as long as it is somebody's.
//
// Only while the league is in its cloud room: a copy of it is where trades get
// tried out, and nobody else's numbers belong there. (A league that was never
// online has only this device's person, who has "Your team exempt".)
export const userTeamsExact = (s: {
	exceptUserTeam: boolean;
	allUserTeams: boolean;
	connected: boolean;
	userTids: readonly number[];
	collegeUserSids: readonly number[] | undefined;
}): number[] =>
	s.exceptUserTeam && s.allUserTeams && s.connected
		? [
				...s.userTids,
				...(s.collegeUserSids ?? []).map((sid) => SCHOOL_TID_OFFSET + sid),
			]
		: [];

// The teams "Your team exempt" shows exact on THIS device: its own team, and
// the school it coaches. Only its own - in a cloud league userTids holds every
// league mate's team, and each of them sees their own - unless the league has
// "All user teams" on (userTeamsExact).
//
// None when the league waits for the cloud and isn't connected to it. A clone,
// or the league opened offline, is where trades get tried out, and a player
// traded onto your team there must not show what he really is. None either
// while this device has put its own team back on the tens digit (for a
// screenshot), or when it has no team of its own (spectating).
export const userExactTids = (
	s: {
		cloudOnly: boolean;
		userTeamToo: boolean;
		spectator: boolean;
		userTid: number | undefined;
		userSid: number | undefined;
	} & Parameters<typeof userTeamsExact>[0],
): number[] => {
	if (!s.exceptUserTeam || s.userTeamToo || (s.cloudOnly && !s.connected)) {
		return [];
	}
	const tids = new Set<number>();
	if (!s.spectator && s.userTid !== undefined) {
		tids.add(s.userTid);
	}
	if (s.userSid !== undefined) {
		tids.add(SCHOOL_TID_OFFSET + s.userSid);
	}
	for (const tid of userTeamsExact(s)) {
		tids.add(tid);
	}
	return [...tids];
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
// his seasons elsewhere too, for as long as he's on it. (And once he's gone,
// what it showed of him stays shown: revealedThrough.)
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

// PHASE.PLAYOFFS, written out for the same reason as RETIRED_TID: past it, the
// season's games are over.
const PLAYOFFS_PHASE = 3;

// Once a rating is revealed, it stays revealed (Alex, 12-18).
//
// While a player is on this device's own team (rules.exactTids), his whole
// career up to then is shown exact - and anyone could have screenshotted it.
// So when he leaves, everything it showed of him stays shown: every season of
// his up to the last one he spent on the team, his years elsewhere before he
// came included. What he does after he leaves is the future, and goes back to
// the tens digit (unless he comes back).
//
// Returns that last season, or undefined if he was never on the team (or the
// device has no own team shown exact: setting off, not connected, put back for
// a screenshot - the same switches as for the man on the team now).
//
// Evidence that he was on it, and when: his stats rows (a stretch on a team
// during a season's games, in order), and his moves (joining a team, and for a
// trade the team he left). A device's own team = the one it has now; a team it
// ran before doesn't count, since in a cloud league the season-by-season
// userTid before it joined is somebody else's.
//
// The season he left in is shown only if what it showed then is still what his
// row says. Rows of earlier seasons are done. His row for the season he left in
// is done too if he left after that season's games, but if he left during them
// it can have changed since: under daily progs it moves through the games (a
// row with opening-night ratings), and an injury can add a row. So then it's
// the season before.
export const revealedThrough = (
	p: {
		stats: readonly { season: number; tid: number }[];
		transactions?: readonly {
			season: number;
			phase: number;
			tid: number;
			fromTid?: number;
		}[];
		ratings: readonly { season: number; opening?: unknown }[];
	},
	rules: CoarseRules,
): number | undefined => {
	const own = rules.exactTids;
	if (own.length === 0) {
		return undefined;
	}

	let last: number | undefined;
	// Whether he was still on the team once that season's games were over.
	let afterGames = false;
	const onTeam = (season: number, stillAfterGames: boolean) => {
		if (last === undefined || season > last) {
			last = season;
			afterGames = stillAfterGames;
		} else if (season === last && stillAfterGames) {
			afterGames = true;
		}
	};

	const { stats } = p;
	for (let i = 0; i < stats.length; i++) {
		const row = stats[i]!;
		if (own.includes(row.tid)) {
			// Still there after the games if no later stretch that season was
			// somewhere else.
			let stayed = true;
			for (
				let j = i + 1;
				j < stats.length && stats[j]!.season === row.season;
				j++
			) {
				if (!own.includes(stats[j]!.tid)) {
					stayed = false;
				}
			}
			onTeam(row.season, stayed);
		}
	}
	for (const move of p.transactions ?? []) {
		if (
			own.includes(move.tid) ||
			(move.fromTid !== undefined && own.includes(move.fromTid))
		) {
			onTeam(move.season, move.phase > PLAYOFFS_PHASE);
		}
	}

	if (last === undefined || afterGames) {
		return last;
	}
	const seasonRows = p.ratings.filter((row) => row.season === last);
	const moved = seasonRows.length > 1 || seasonRows.some((row) => row.opening);
	return moved ? last - 1 : last;
};

// Is one of his seasons shown exact because it was revealed (revealedThrough)?
export const revealedSeason = (
	season: number | undefined,
	through: number | undefined,
): boolean =>
	season !== undefined && through !== undefined && season <= through;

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

// What a page needs to know about a player to tell which of his seasons are
// shown coarse: coarseRowFacts builds it from the player, on either thread.
export type CoarseRowFacts = {
	// Where he is now.
	tid: number | undefined;
	draftYear: number | undefined;
	// proRatingsFrom.
	proFrom: number | undefined;
	// revealedThrough.
	revealed: number | undefined;
};

export const coarseRowFacts = (
	p: Parameters<typeof revealedThrough>[0] & {
		tid: number;
		draft: { year: number };
		school?: unknown;
	},
	rules: CoarseRules,
): CoarseRowFacts => ({
	tid: p.tid,
	draftYear: p.draft.year,
	proFrom: proRatingsFrom(p),
	revealed: revealedThrough(p, rules),
});

// IS THIS SEASON OF HIS SHOWN WITH ONLY THE TENS DIGIT? The one question every
// page asks of a ratings row (player.format, the player page's colours, the
// trade history, the cards...), with every exemption in it, so no page answers
// it with part of the rule:
// - Coarse Ratings is on (`on`),
// - he isn't spared as a whole (retired, on this device's own team, an
//   undrafted prospect: exemptFromCoarseRatings),
// - the row is at a level shown coarse,
// - it isn't a season this device was shown exact (revealedThrough),
// - and it isn't one of his prospect seasons, where those are exempt.
//
// The same on every page (Alex, 12-21: an undrafted free agent's exact numbers
// were on his quick look but tens digits in the Free Agents table). A page
// with several seasons of one player, or several players, on two scales at
// once reads each row's scale off format's "coarse" attr (peakShownRow), and a
// table off its cells (DataTable's processRows).
export const seasonShownCoarse = (
	on: boolean,
	facts: CoarseRowFacts,
	season: number | undefined,
	rules: CoarseRules,
): boolean =>
	on &&
	!exemptFromCoarseRatings(facts.tid, atAnyLevel(rules)) &&
	coarseAtLevel(
		rules.level,
		ratingsRowLevel(facts.tid, season, facts.proFrom),
	) &&
	!revealedSeason(season, facts.revealed) &&
	!prospectRatingsSeason(facts.draftYear, season, rules.exceptProspects);

// Is his DRAFT-DAY ovr/pot (format's `draft` attr) shown with only the tens
// digit? Those numbers are the scouting report from his draft class, so they
// go with his prospect seasons: exact where prospects are exempt, or where this
// device was shown that season of his (revealed), or he is spared as a whole.
// Draft day is on the pro side, whatever level he is at now.
export const draftShownCoarse = (
	on: boolean,
	facts: CoarseRowFacts,
	rules: CoarseRules,
): boolean =>
	on &&
	coarseAtLevel(rules.level, "pro") &&
	!rules.exceptProspects &&
	!exemptFromCoarseRatings(facts.tid, atAnyLevel(rules)) &&
	!revealedSeason(facts.draftYear, facts.revealed);

// Where a rating sits among others AS SHOWN, when they are on two scales at
// once - one player's seasons shown exact (revealed, a prospect year) beside
// seasons floored to the tens digit. By decade first, so a 7 (70-79) is above
// a 65; within a decade the tens digit is above the exact numbers, since it
// could be any of them (a 6 beside a 68 might be a 69); exact numbers by their
// number. Only what is shown decides, so no hidden ones digit leaks out of the
// order.
export const shownRatingOrder = (value: number, coarse: boolean): number =>
	coarse ? value * 10 + 9.5 : value;

// His peak row out of rows as shown, each saying whether it came back coarse
// (format's "coarse" ratings attr): the highest by shownRatingOrder, the first
// of equals (as a plain max over one scale picks).
export const peakShownRow = <T extends { ovr: number; coarse?: boolean }>(
	rows: readonly T[],
): T | undefined => {
	let peak: T | undefined;
	let peakOrder = -Infinity;
	for (const row of rows) {
		const order = shownRatingOrder(row.ovr, !!row.coarse);
		if (order > peakOrder) {
			peak = row;
			peakOrder = order;
		}
	}
	return peak;
};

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
// device's own team, or a season of his it was shown while he was (revealed).
// An active player's pro season - or his career, which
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
	// His revealedThrough: a season this device was shown exact is exact here.
	revealed?: number,
): boolean =>
	season === "career"
		? exemptFromCoarseRatings(tid, atAnyLevel(rules)) ||
			careerLevels(tid, proFrom).every((at) => !coarseAtLevel(rules.level, at))
		: !seasonShownCoarse(
				true,
				{ tid, draftYear, proFrom, revealed },
				season,
				rules,
			);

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
	// (A season's ratings day by day: floored where it's made, player.format.)
	"daily",
	// (Whether the row came back floored, player.format.)
	"coarse",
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
//
// Row by row on the one rule (seasonShownCoarse), from the `coarseFacts` attr
// format returns: a season this device was shown exact, a prospect season, a
// season at a level shown exact stay exact. A row by its own `season`, or by
// `season`, the season a one-season format was asked for.
export const coarsenPlayerForDisplay = <
	T extends Record<string, any> & { coarseFacts: CoarseRowFacts },
>(
	p: T,
	ratings: readonly string[],
	rules: CoarseRules,
	season?: number,
): T => {
	const facts = p.coarseFacts;
	const out: Record<string, any> = { ...p };
	const coarsen = (row: any) =>
		seasonShownCoarse(true, facts, row?.season ?? season, rules)
			? coarsenRatingsRow(row, ratings)
			: row;

	if (Array.isArray(p.ratings)) {
		out.ratings = p.ratings.map(coarsen);
	} else if (p.ratings) {
		out.ratings = coarsen(p.ratings);
	}

	if (p.draft && draftShownCoarse(true, facts, rules)) {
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
