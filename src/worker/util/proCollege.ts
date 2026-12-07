import {
	coarseAtLevel,
	type RatingsLevel,
	shownCoarseLevel,
} from "../../common/coarsenRating.ts";
import { isCollegeTid, schoolTid } from "../../common/college.ts";
import g from "./g.ts";

// Whether a player is on the pro side of a league with the college level:
// not at a school, not a high school recruit committed to one, and not done
// at the college level without reaching the pros. Pro lists of players
// (Player Ratings, Bios, Injuries, Export Players) count only these, as BBGM
// counts only its own players.
export const onProSide = (p: { tid: number; school?: { exit?: string } }) =>
	!isCollegeTid(p.tid) && (!p.school || p.school.exit === "draft");

// Where pro pages name a player's college (the "college" attr, Colleges,
// "Best Players From", trivia): the school he left for the draft, by its
// full name. p.college keeps only the school's name ("Badgers"), which
// schools can share and which School Info can rename. undefined for a
// college-level player who hasn't left for the draft (still in school,
// committed out of high school, or done without ever reaching the pros):
// he isn't on the pro side.
export const proCollege = (p: {
	college?: string;
	school?: { sid: number; exit?: string };
}): { name: string; sid?: number } | undefined => {
	const plain = { name: p.college && p.college !== "" ? p.college : "None" };
	if (!p.school || !g.get("collegeLevel")) {
		return plain;
	}
	if (p.school.exit !== "draft") {
		return undefined;
	}
	const s = g.get("schoolInfoCache")[p.school.sid];
	return s ? { name: `${s.region} ${s.name}`, sid: p.school.sid } : plain;
};

// The school a player left for the draft, as pro pages link it: its college
// roster in his last season there (his draft year). undefined where his
// college is just a name (no college level, or never at one of its schools).
export const collegeSchoolLink = (p: {
	college?: string;
	school?: { sid: number; exit?: string };
	draft: { year: number };
}) => {
	const sid = p.school ? proCollege(p)?.sid : undefined;
	const s = sid === undefined ? undefined : g.get("schoolInfoCache")[sid];
	return sid === undefined || !s
		? undefined
		: { tid: schoolTid(sid), abbrev: s.abbrev, season: p.draft.year };
};

// His ratings rows as the pro lists count them (Player Rankings, Advanced
// Player Search): a college-level player keeps a row for every college season
// since stage 30, but pro lists start at his draft row, as a prospect's do.
// One still in school, or done without the pros, keeps only his latest row,
// as before.
export const proRatingsOnly = <
	P extends {
		ratings: { season: number }[];
		draft: { year: number };
		school?: { exit?: string };
	},
>(
	p: P,
): P => {
	if (!p.school || p.ratings.length <= 1) {
		return p;
	}
	const rows =
		p.school.exit === "draft"
			? p.ratings.filter((row) => row.season >= p.draft.year)
			: [];
	if (rows.length === p.ratings.length) {
		return p;
	}
	return {
		...p,
		ratings: rows.length > 0 ? rows : p.ratings.slice(-1),
	};
};

// Which level(s) the league's coarse ratings cover ("both" without the
// college level), and whether a level's ratings are shown coarse.
export const coarseLevel = () =>
	shownCoarseLevel(g.get("collegeLevel"), g.get("hideRatingsOnesDigitLevel"));
export const coarseRatingsAt = (at: RatingsLevel) =>
	g.get("hideRatingsOnesDigit") && coarseAtLevel(coarseLevel(), at);
