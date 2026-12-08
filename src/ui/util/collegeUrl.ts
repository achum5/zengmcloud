import { helpers } from "./helpers.ts";

// Where a player's college links on pro pages: a school of the league's
// college level opens its History (Alex 12-08: the College link goes to the
// college's history page); any other college its Best Players From list.
export const collegeUrl = (
	college: string,
	collegeSchool: { tid: number; abbrev: string } | undefined,
) =>
	collegeSchool
		? helpers.leagueUrl([
				"team_history",
				`${collegeSchool.abbrev}_${collegeSchool.tid}`,
			])
		: helpers.leagueUrl([
				"frivolities",
				"most",
				"college",
				window.encodeURIComponent(college),
			]);
