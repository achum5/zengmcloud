import { schoolTid } from "../../../common/college.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import { schoolBudgetFor } from "../../../common/collegeBudget.ts";
import { collegeMoneyScale } from "../../../common/collegeNil.ts";
import g from "../../util/g.ts";
import type { School } from "../../../common/collegeTypes.ts";
import type { Team } from "../../../common/types.ts";
import { DEFAULT_PLAY_THROUGH_INJURIES } from "../../../common/constants.ts";

// A school as the pro code reads a team (its tid the school tid, its
// conference its division too), so the pro team reads (getFormattedAll with
// college) serve schools: their season rows and stats are pro rows already
// (collegeTypes.ts SchoolSeason).
export const schoolAsTeam = (s: School): Team => {
	const budget = schoolBudgetFor(
		s,
		(g.get("collegeUserSids") ?? []).includes(s.sid),
		collegeMoneyScale(g.get("salaryCap")),
	);
	return {
		tid: schoolTid(s.sid),
		cid: s.cid,
		did: s.cid,
		region: s.region,
		name: s.name,
		abbrev: s.abbrev,
		imgURL: schoolLogo(s),
		imgURLSmall: s.imgURLSmall,
		colors: s.colors,
		budget,
		initialBudget: {
			coaching: budget.coaching,
			facilities: budget.facilities,
			health: budget.health,
			scouting: budget.scouting,
		},
		strategy: "rebuilding",
		pop: s.pop,
		stadiumCapacity: s.stadiumCapacity,
		prestige: s.prestige,
		state: s.state,
		adjustForInflation: false,
		disabled: false,
		keepRosterSorted: s.keepRosterSorted ?? true,
		playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
		autoTicketPrice: s.autoTicketPrice,
	};
};
