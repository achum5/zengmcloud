import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { g } from "../../util/index.ts";

// A real players league keeping its real classes (Alex, 2026-12-07: "real
// drafts stay real"): a real prospect plays at the school his real college
// is, and goes to the draft in his real draft year (p.draft.year, kept),
// not by the declare odds - or sooner, once he's out of eligibility. With
// college replacing real classes, real players go like anyone.
export const keepsRealDraftYear = (p: { real?: boolean }) =>
	!!p.real &&
	!(
		g.get("collegeLevel") &&
		__SPORT === "basketball" &&
		g.get("collegeReplaceRealClasses")
	);

export const realDraftYear = (p: {
	draft: { year: number };
	school?: { year0: number };
}) =>
	Math.min(
		p.draft.year,
		p.school ? p.school.year0 + COLLEGE_SEASONS - 1 : Infinity,
	);

// Such a player at school or committed to one (or a high schooler being
// recruited: realRecruits.ts), still to go to the draft.
export const isRealAtCollege = (p: {
	real?: boolean;
	school?: { exit?: string };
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
