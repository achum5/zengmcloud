import {
	COLLEGE_SEASONS,
	isCommittedHighSchooler,
} from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import player from "../player/index.ts";
import { collegeKeyOf } from "./bbgmColleges.ts";
import { keepsRealDraftYear } from "./realDraft.ts";
import { FRESHMAN_AGE, ratingsAsOf } from "./setup.ts";

// REAL PROSPECTS RECRUITED IN THE GAME (Alex, 2026-12-07: "until a player
// decides where he's going to school, it doesnt show his college"). In a
// real players league, a real prospect already in college when the schools
// arrive plays at his real school (setup.ts convertMadeUpClasses). One
// still in high school then, whose real college is a Division I school,
// shows no college: he's recruited with his high school class like anyone
// (recruiting.ts startRecruitingClass), in place of a made-up recruit, and
// goes where he commits - Cam Boozer in a league from 2000 could end up at
// Kentucky. He still goes to the draft in his real year. Those who never
// played Division I (straight from high school, overseas, smaller
// colleges) are left as they are; one whose College line is still his high
// school (today's high schoolers) is recruited too.

// His first college season, as a high school senior's class goes: the
// season he's 19 by the spring of (never after his real draft).
export const firstCollegeSeason = (p: {
	born: { year: number };
	draft: { year: number };
}) => Math.min(p.born.year + FRESHMAN_AGE, p.draft.year);

// Real players' data gives the high school (or prep program) as the
// College line of a prospect still in high school today.
const HIGH_SCHOOL_LINE = /\bhs\b|high school|academy|\bprep\b|overtime elite/i;
export const isHighSchoolLine = (college: string) =>
	HIGH_SCHOOL_LINE.test(college) && !/United States/.test(college);

// A real prospect who'll be recruited rather than placed at his real
// school when the schools arrive (setup.ts convertMadeUpClasses): his
// college is a Division I school, or he's still at his high school.
// (One still at his high school past the age, before his draft: with the
// next class.)
export const recruitedLater = (
	p: {
		real?: boolean;
		college: string;
		born: { year: number };
		draft: { year: number };
	},
	season: number,
) =>
	!!p.real &&
	((firstCollegeSeason(p) > season && collegeKeyOf(p.college) !== undefined) ||
		(isHighSchoolLine(p.college) && p.draft.year > season));

const recruitYear0 = (
	p: { born: { year: number }; draft: { year: number } },
	season: number,
) => Math.max(firstCollegeSeason(p), season + 1);

// Real prospects not in college yet lose their real college, to be
// recruited when their class comes (collegeRecruitYear0). Run when the
// schools arrive and as each college season starts (for new prospects, and
// leagues from before 2026-12-07, whose real high schoolers were committed
// to their real schools when the schools arrived: uncommitted now; made-up
// high schoolers committed when college arrived before 2026-12-08 too).
export const hideRealProspects = async () => {
	const season = g.get("season");
	let count = 0;
	for (const p of [
		...(await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)),
		// (Committed: college players since version 108.)
		...(
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).filter(isCommittedHighSchooler),
	]) {
		if (p.collegeRecruitYear0 !== undefined || p.draft.year < season) {
			continue;
		}
		let year0;
		if (p.school) {
			// (Made-up ones too: committed when college arrived before
			// 2026-12-08, recruited with their class since.)
			if (p.school.exit !== undefined || p.school.year0 <= season) {
				continue;
			}
			year0 = p.school.year0;
			delete p.school;
			p.tid = PLAYER.UNDRAFTED;
			// Back in his own class: committing moved his draft year (setup.ts
			// putAtSchool), his ratings are still dated his draft. A made-up
			// one at least a one-and-done's, as setup.ts convertMadeUpClasses
			// leaves him.
			p.draft.year = p.ratings.at(-1)!.season;
			if (!p.real && p.draft.year < year0) {
				p.draft.year = year0;
			}
		} else if (p.real && recruitedLater(p, season)) {
			year0 = recruitYear0(p, season);
		} else {
			continue;
		}
		p.collegeRecruitYear0 = year0;
		p.college = "";
		await idb.cache.players.put(p);
		count += 1;
	}
	return count;
};

// The prospects joining the high school class whose first college season
// is year0 (real ones, and made-up ones still in high school when college
// arrived: setup.ts convertMadeUpClasses) (and any who missed their class but can still play a
// season before their draft), made recruits: his ratings taken back to the
// freshman he'd be (a prospect's are as of his draft), and his value as a
// recruit's is (setup.ts calibrateClass).
export const realRecruitsFor = async (year0: number) => {
	const joining: Player[] = [];
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		if (
			p.collegeRecruitYear0 === undefined ||
			p.collegeRecruitYear0 > year0 ||
			p.draft.year < year0 ||
			p.school
		) {
			continue;
		}
		delete p.collegeRecruitYear0;
		p.tid = PLAYER.COLLEGE;
		p.college = "";
		await ratingsAsOf(p, year0);
		p.value = player.value(p, { ovrMean: 47, ovrStd: 10 });
		joining.push(p);
	}
	return joining;
};

// A recruit from a draft class who signs (realRecruitsFor): a real class
// kept goes to the draft in his real year (realDraft.ts); otherwise when
// his eligibility runs out, as any recruit (genFreshman).
export const realSigneeDraftYear = (p: Player, year0: number) => {
	if (!keepsRealDraftYear(p)) {
		p.draft.year = year0 + COLLEGE_SEASONS - 1;
	}
};

// A real recruit nobody signed: a draft prospect again, in his own class,
// his ratings brought along to his draft as a prospect's are (BBGM's progs a
// season at a time; before 2026-12-08 develop's new-player mode, which made
// him a year younger for each season).
export const backToProspects = async (p: Player) => {
	const season = g.get("season");
	delete p.recruit;
	p.tid = PLAYER.UNDRAFTED;
	p.college = "";
	if (p.draft.year < season) {
		p.draft.year = season;
	}
	await ratingsAsOf(p, p.draft.year);
	await player.updateValues(p);
	await idb.cache.players.put(p);
};
