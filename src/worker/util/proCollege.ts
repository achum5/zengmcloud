import {
	coarseAtLevel,
	type CoarseRules,
	type RatingsLevel,
	shownCoarseLevel,
	userExactTids,
	userTeamsExact,
} from "../../common/coarsenRating.ts";
import {
	collegeLineName,
	isCollegeTid,
	schoolTid,
} from "../../common/college.ts";
import { BUILT_IN_ABBREVS } from "../../common/collegeLogo.ts";
import { collegeKeyOf } from "../core/collegeLevel/bbgmColleges.ts";
import { getSyncEngine } from "../core/sync/engineHolder.ts";
import { partHere } from "../core/sync/partHere.ts";
import g from "./g.ts";
import { toUI } from "./toUI.ts";

// Whether a player is on the pro side of a league with the college level:
// not at a school, not a high school recruit committed to one, and not done
// at the college level without reaching the pros. Pro lists of players
// (Player Ratings, Bios, Injuries, Export Players) count only these, as BBGM
// counts only its own players.
export const onProSide = (p: { tid: number; school?: { exit?: string } }) =>
	!isCollegeTid(p.tid) && (!p.school || p.school.exit === "draft");

// Where pro pages name a player's college (the "college" attr, Colleges,
// "Best Players From", trivia): the school he left for the draft, by the
// name a College line gives it (common/college.ts collegeLineName: "Georgia",
// not "Bulldogs"), read from the school itself so School Info's names win.
// undefined for a college-level player who hasn't left for the draft (still
// in school, committed out of high school, or done without ever reaching the
// pros): he isn't on the pro side.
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
	const name = collegeLineName(g.get("schoolInfoCache"), p.school.sid);
	return name !== undefined ? { name, sid: p.school.sid } : plain;
};

// A player's College line wherever it is written out - news, a push, draft
// night, a card, a file: for one who has left a school of the league's
// college level (for the draft, graduated or quit), that school by its
// College line name, as it is named now; otherwise his stored line, "" if
// none. (p.college is written when he leaves - draftClass.ts enterDraft,
// portal.ts leaveCollege - and before 2026-12-20 kept the nickname alone.)
export const collegeLine = (p: {
	college?: string;
	school?: { sid: number; exit?: string };
}): string => {
	if (p.school?.exit !== undefined && g.get("collegeLevel")) {
		const name = collegeLineName(g.get("schoolInfoCache"), p.school.sid);
		if (name !== undefined) {
			return name;
		}
	}
	return p.college ?? "";
};

// The league's school a player's College line names, as pro pages link it
// (its school History, Alex 12-08): the school he left for the draft, or for
// a pro from before the college level (no p.school) the school his college
// name is (bbgmColleges.ts, as setup.ts places draft prospects), if the
// league has it. undefined where his college is just a name (no college
// level, or a college that isn't one of the league's schools): Best Players
// From.
export const collegeSchoolLink = (p: {
	college?: string;
	school?: { sid: number; exit?: string };
}): { tid: number; abbrev: string } | undefined => {
	if (!g.get("collegeLevel")) {
		return undefined;
	}
	let sid: number | undefined;
	if (p.school) {
		sid = proCollege(p)?.sid;
	} else {
		const key = collegeKeyOf(p.college);
		sid = key === undefined ? undefined : BUILT_IN_ABBREVS.indexOf(key);
	}
	const s =
		sid === undefined || sid < 0 ? undefined : g.get("schoolInfoCache")[sid];
	return sid === undefined || !s
		? undefined
		: { tid: schoolTid(sid), abbrev: s.abbrev };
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

// The settings of "Your team exempt" that hold for the whole league. Connected =
// this league joined to its cloud room right now.
const userTeamRule = () => ({
	exceptUserTeam: g.get("hideRatingsOnesDigitExceptUserTeam"),
	allUserTeams: g.get("hideRatingsOnesDigitAllUserTeams"),
	connected: getSyncEngine() !== undefined,
	userTids: g.get("userTids"),
	collegeUserSids: g.get("collegeUserSids"),
});

// The league's own rule: who the coarse display spares for everybody - with
// "All user teams", every team a person runs.
//
// What's written down for the whole league to read - the glance, a push
// notification, news - goes by this alone, or the writer's own team would go
// out exact to everyone.
export const leagueCoarseRules = (): CoarseRules => ({
	exceptProspects: g.get("hideRatingsOnesDigitExceptProspects"),
	level: coarseLevel(),
	exactTids: userTeamsExact(userTeamRule()),
});

// Who the coarse display spares on THIS device (common/coarsenRating.ts
// CoarseRules): the league's rule, and under "Your team exempt" its own team.
export const coarseRules = (): CoarseRules => ({
	...leagueCoarseRules(),
	exactTids: g.get("hideRatingsOnesDigitExceptUserTeam")
		? userExactTids({
				...userTeamRule(),
				cloudOnly: g.get("hideRatingsOnesDigitUserTeamCloudOnly"),
				userTeamToo: g.get("hideRatingsOnesDigitUserTeamToo"),
				// (An assistant GM's team is their own to look at.)
				spectator: g.get("spectator") && !partHere()?.team,
				userTid: g.get("userTid"),
				userSid: g.get("userSid"),
			})
		: [],
});

// Under "Only while connected" and "All user teams", the league joining or leaving its
// room changes who's shown exact: the pages showing players are drawn again.
export const coarseConnectionChanged = () => {
	try {
		if (
			!g.get("hideRatingsOnesDigit") ||
			!g.get("hideRatingsOnesDigitExceptUserTeam") ||
			!(
				g.get("hideRatingsOnesDigitUserTeamCloudOnly") ||
				g.get("hideRatingsOnesDigitAllUserTeams")
			)
		) {
			return;
		}
	} catch {
		// (No league loaded: nothing on screen to redraw.)
		return;
	}
	void toUI("realtimeUpdate", [["playerMovement"]]);
};
