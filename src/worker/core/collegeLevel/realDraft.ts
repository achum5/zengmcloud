import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { g } from "../../util/index.ts";

// A real players league keeping its real classes (Alex, 2026-12-07: "real
// drafts stay real"): a real prospect plays at the school his real college
// is, and goes to the draft in his real draft year (p.draft.year, kept),
// not by the declare odds - or sooner, once he's out of eligibility. With
// college replacing real classes, real players go like anyone.
// A career College History writes that ends with his draft (history.ts,
// PlayerSchool.until) goes the same way, whoever he is.
export const keepsRealDraftYear = (p: {
	real?: boolean;
	school?: { until?: number };
}) =>
	p.school?.until !== undefined ||
	(!!p.real &&
		!(
			g.get("collegeLevel") &&
			__SPORT === "basketball" &&
			g.get("collegeReplaceRealClasses")
		));

export const realDraftYear = (p: {
	draft: { year: number };
	school?: { year0: number; until?: number };
}) =>
	p.school?.until ??
	Math.min(
		p.draft.year,
		p.school ? p.school.year0 + COLLEGE_SEASONS - 1 : Infinity,
	);

// Such a player at school or committed to one (or a high schooler being
// recruited: realRecruits.ts), still to go to the draft.
export const isRealAtCollege = (p: {
	real?: boolean;
	school?: { exit?: string; until?: number };
	recruit?: { transfer?: unknown };
}) =>
	((!!p.school && p.school.exit === undefined) ||
		(!!p.recruit && !p.recruit.transfer)) &&
	keepsRealDraftYear(p);

const collegeOn = () => g.get("collegeLevel") && __SPORT === "basketball";

// College fills real draft classes too (a league setting; Alex, 2026-12-04).
export const collegeReplacesReal = () =>
	collegeOn() && g.get("collegeReplaceRealClasses");

// Does this draft class come from the college level? From the season the
// schools arrived, unless the class has real players and the league keeps
// real classes.
export const collegeFeedsDraft = (
	draftYear: number,
	classPlayers: { real?: boolean }[],
) => {
	if (!collegeOn()) {
		return false;
	}
	const from = g.get("collegeDraftFrom");
	if (from === undefined || draftYear < from) {
		return false;
	}
	return collegeReplacesReal() || !classPlayers.some((p) => p.real);
};

// The class a real player really belongs to: his real draft year, kept on
// collegeRealTarget (his draft-day ratings) once college moved his
// draft.year (with college replacing real classes, draft.year is his last
// season of eligibility).
export const realClassYear = (p: {
	draft: { year: number };
	collegeRealTarget?: { season: number };
}) => p.collegeRealTarget?.season ?? p.draft.year;

// Draft years that are real classes: a real player still to be drafted (a
// prospect, a high schooler, a college player) belongs to them. They stay
// real players only, with no made-up overseas players added (Alex,
// 2026-12-09: without college the real 2026 draft is 60 of 60 real); made-up
// ones come back for the classes past the real data.
export const realClassYears = (
	players: {
		real?: boolean;
		draft: { year: number };
		collegeRealTarget?: { season: number };
	}[],
) => {
	const years = new Set<number>();
	for (const p of players) {
		if (p.real) {
			years.add(realClassYear(p));
		}
	}
	return years;
};

// Draft years whose class is mostly real: more of its players still to be
// drafted are real than half a normal class (`half`), the line BBGM's own
// draft classes draw (genPlayersWithoutSaving: past it, the made-up rest of a
// class are scrubs). A college class makes none of its made-up players pros
// who'd go in one of them (setup.ts calibrateClass).
export const fullRealClassYears = (
	players: {
		real?: boolean;
		draft: { year: number };
		collegeRealTarget?: { season: number };
	}[],
	half: number,
) => {
	const counts = new Map<number, number>();
	for (const p of players) {
		if (p.real) {
			const year = realClassYear(p);
			counts.set(year, (counts.get(year) ?? 0) + 1);
		}
	}
	const years = new Set<number>();
	for (const [year, n] of counts) {
		if (n > half) {
			years.add(year);
		}
	}
	return years;
};
