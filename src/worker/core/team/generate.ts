import { helpers, g } from "../../util/index.ts";
import type { Team } from "../../../common/types.ts";
import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	DEFAULT_TEAM_COLORS,
} from "../../../common/constants.ts";
import finances from "../finances/index.ts";
import genRandomJersey from "./genRandomJersey.ts";
import isValidJersey from "./isValidJersey.ts";
import { cleanTeamGear } from "../../../common/playerGear.ts";

/**
 * Create a new team object.
 *
 * @memberOf core.team
 * @param {Object} tm Team metadata object, likely from core.league.create.
 * @return {Object} Team object to insert in the database.
 */
// If I ever type this, ensure that at least one of budget and popRank is set
const generate = (tm: any): Team => {
	const strategy = Object.hasOwn(tm, "strategy") ? tm.strategy : "rebuilding";

	const budget = tm.budget ?? {
		coaching: finances.defaultBudgetLevel(tm.popRank),
		facilities: finances.defaultBudgetLevel(tm.popRank),
		health: finances.defaultBudgetLevel(tm.popRank),
		scouting: finances.defaultBudgetLevel(tm.popRank),
		ticketPrice: helpers.defaultTicketPrice(tm.popRank),
	};

	const jersey = isValidJersey(tm.jersey) ? tm.jersey : genRandomJersey();

	const t: Team = {
		tid: tm.tid,
		cid: tm.cid,
		did: tm.did,
		region: tm.region,
		name: tm.name,
		abbrev: tm.abbrev,

		// imgURL is always a string, imgURLSmall is undefined if not present
		imgURL: tm.imgURL ?? "",
		imgURLSmall: tm.imgURLSmall === "" ? undefined : tm.imgURLSmall,

		budget,
		initialBudget: tm.initialBudget ?? {
			coaching: budget.coaching,
			facilities: budget.facilities,
			health: budget.health,
			scouting: budget.scouting,
		},
		strategy,
		depth: tm.depth,
		colors: tm.colors ? tm.colors : DEFAULT_TEAM_COLORS,
		jersey,
		pop: tm.pop ?? 0,
		stadiumCapacity: tm.stadiumCapacity ?? g.get("defaultStadiumCapacity"),
		retiredJerseyNumbers: tm.retiredJerseyNumbers ?? [],
		adjustForInflation: tm.adjustForInflation ?? true,
		disabled: tm.disabled ?? false,
		keepRosterSorted: tm.keepRosterSorted ?? true,
		autoTicketPrice: tm.autoTicketPrice ?? true,
		restInGarbageTime: tm.restInGarbageTime ?? true,
		playThroughInjuries:
			tm.playThroughInjuries ?? DEFAULT_PLAY_THROUGH_INJURIES,
	};

	if (tm.firstSeasonAfterExpansion !== undefined) {
		t.firstSeasonAfterExpansion = tm.firstSeasonAfterExpansion;
	}

	if (tm.srID !== undefined) {
		t.srID = tm.srID;
	}

	if (__SPORT === "football" && tm.depth === undefined) {
		t.depth = {
			QB: [],
			RB: [],
			WR: [],
			TE: [],
			OL: [],
			DL: [],
			LB: [],
			CB: [],
			S: [],
			K: [],
			P: [],
			KR: [],
			PR: [],
		};
	} else if (__SPORT === "hockey" && tm.depth === undefined) {
		t.depth = {
			F: [],
			D: [],
			G: [],
		};
	} else if (__SPORT === "baseball" && tm.depth === undefined) {
		t.depth = {
			L: [],
			LP: [],
			D: [],
			DP: [],
			P: [],
		};
	}

	if (tm.draftLottery) {
		t.draftLottery = tm.draftLottery;
	}
	if (tm.colaAside) {
		t.colaAside = tm.colaAside;
	}

	// Fork-added optional team fields. Preserve them on import/export - otherwise
	// this whitelist silently drops them, losing a team's court customization and
	// its whole sportsbook wallet + bet history on any export/re-import.
	if (tm.court !== undefined) {
		t.court = tm.court;
	}

	if (tm.sportsbook !== undefined) {
		t.sportsbook = tm.sportsbook;
	}

	if (tm.jerseySkins !== undefined) {
		t.jerseySkins = tm.jerseySkins;
	}

	// (Its home building's name and signs and its banners' style, from Team
	// Info: put on before this in a new real players league.)
	if (tm.venue !== undefined) {
		t.venue = tm.venue;
	}

	if (tm.banners !== undefined) {
		t.banners = tm.banners;
	}

	// (Team Gear, see common/playerGear.ts: only what a team can wear.)
	const gear = cleanTeamGear(tm.gear);
	if (gear) {
		t.gear = gear;
	}

	// College leagues
	if (typeof tm.prestige === "number") {
		t.prestige = tm.prestige;
	}
	if (typeof tm.state === "string") {
		t.state = tm.state;
	}
	if (typeof tm.collegeFacilities === "number") {
		t.collegeFacilities = tm.collegeFacilities;
	}
	if (typeof tm.collegeCoachYears === "number") {
		t.collegeCoachYears = tm.collegeCoachYears;
	}
	if (Array.isArray(tm.collegePros)) {
		t.collegePros = tm.collegePros;
	}
	if (typeof tm.collegePromiseRep === "number") {
		t.collegePromiseRep = tm.collegePromiseRep;
	}
	if (typeof tm.collegePrestigeFloor === "number") {
		t.collegePrestigeFloor = tm.collegePrestigeFloor;
	}

	return t;
};

export default generate;
