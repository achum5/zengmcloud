import { schoolTid } from "./college.ts";
import { schoolBudgetFor } from "./collegeBudget.ts";
import type { School, SchoolFields } from "./collegeTypes.ts";
import { DEFAULT_PLAY_THROUGH_INJURIES } from "./constants.ts";

// A SCHOOL'S ROW IN THE TEAMS STORE (version 102, common/collegeTypes.ts
// School): its own fields, and the rest of a pro team's row filled in the
// way schoolAsTeam has always shown a school as a team. Made for a new
// school, and for one saved in the schools store of versions 83-101 (the
// database upgrade, league files, an old build's sync changes). Changes s
// in place and returns it.
export const schoolTeamRow = (s: SchoolFields): School => {
	const row = s as School;
	row.tid = schoolTid(s.sid);
	// No divisions in college: each conference is its own.
	row.did = s.cid;
	row.budget ??= schoolBudgetFor(s, false);
	row.initialBudget ??= {
		coaching: row.budget.coaching,
		facilities: row.budget.facilities,
		health: row.budget.health,
		scouting: row.budget.scouting,
	};
	row.strategy ??= "rebuilding";
	row.adjustForInflation ??= false;
	row.disabled ??= false;
	row.playThroughInjuries ??= [...DEFAULT_PLAY_THROUGH_INJURIES];
	return row;
};

// A school from the schools store of versions 83-101: keyed by sid, no tid.
export const isLegacySchool = (s: unknown): s is SchoolFields =>
	!!s &&
	typeof s === "object" &&
	typeof (s as any).sid === "number" &&
	(s as any).tid === undefined;
