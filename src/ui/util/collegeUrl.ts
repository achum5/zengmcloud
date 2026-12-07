import { helpers } from "./helpers.ts";

// Where a player's college links on pro pages: a school of the league's
// college level opens its college roster in his last season there (Alex
// 12-07: a draft prospect's school is his college team, not everyone who
// ever played there); any other college its Best Players From list.
export const collegeUrl = (
	college: string,
	collegeSchool: { tid: number; abbrev: string; season: number } | undefined,
) =>
	collegeSchool
		? helpers.leagueUrl([
				"roster",
				`${collegeSchool.abbrev}_${collegeSchool.tid}`,
				collegeSchool.season,
			])
		: helpers.leagueUrl([
				"frivolities",
				"most",
				"college",
				window.encodeURIComponent(college),
			]);
