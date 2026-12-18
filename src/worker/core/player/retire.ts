import { PLAYER } from "../../../common/constants.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import madeHof from "./madeHof.ts";
import type { Conditions, Player } from "../../../common/types.ts";
import { player } from "../index.ts";
import addAward from "./addAward.ts";
import { endContractEarly } from "../contract/index.ts";
import {
	COLLEGE_HOF_AWARD,
	collegeStatsRows,
	type StatsLevel,
} from "../../../common/college.ts";

/**
 * Into the Hall of Fame if his career made it (madeHof), with the award and
 * the news. The pros' when he retires; the College Hall of Fame's (level
 * "college", p.collegeHof) when his college career ends
 * (collegeLevel/hallOfFame.ts). Whether he went in.
 */
export const addToHof = (
	p: Player,
	conditions: Conditions,
	{
		forceHofNotification = false,
		level = "pro",
	}: {
		forceHofNotification?: boolean;
		level?: StatsLevel;
	} = {},
) => {
	const college = level === "college";
	if ((college ? p.collegeHof : p.hof) || !madeHof(p, level)) {
		return false;
	}
	if (college) {
		p.collegeHof = 1;
	} else {
		p.hof = 1;
	}
	addAward(p, {
		season: g.get("season"),
		type: college ? COLLEGE_HOF_AWARD : "Inducted into the Hall of Fame",
	});

	// (A college career's: every school he played for, on the college side.)
	const tids = college
		? [...new Set(collegeStatsRows(p.stats).map((row) => row.tid))]
		: p.statsTids;
	logEvent(
		{
			type: "hallOfFame",
			text: `<a href="${helpers.leagueUrl(["player", p.pid])}">${
				p.firstName
			} ${p.lastName}</a> was inducted into the <a href="${helpers.leagueUrl(
				college ? ["hall_of_fame", "college"] : ["hall_of_fame"],
			)}">${college ? "College Hall of Fame" : "Hall of Fame"}</a>.`,
			showNotification:
				!college &&
				(p.statsTids.includes(g.get("userTid")) || forceHofNotification),
			pids: [p.pid],
			tids,
			score: 20,
		},
		conditions,
	);
	return true;
};

/**
 * Have a player retire, including all event and HOF bookkeeping.
 *
 * This just updates a player object. You need to write it to the database after.
 *
 * @memberOf core.player
 * @param {IDBTransaction} ot An IndexedDB transaction on events.
 * @param {Object} p Player object.
 * @return {Object} p Updated (retired) player object.
 */
const retire = async (
	p: Player,
	conditions?: Conditions,
	{
		logRetiredEvent = true,
		forceHofNotification = false,
	}: {
		logRetiredEvent?: boolean;
		forceHofNotification?: boolean;
	} = {},
) => {
	if (conditions && logRetiredEvent) {
		logEvent(
			{
				type: "retired",
				text: `<a href="${helpers.leagueUrl(["player", p.pid])}">${
					p.firstName
				} ${p.lastName}</a> retired.`,
				showNotification: false,
				pids: [p.pid],
				tids: [p.tid],
				score: p.tid >= 0 ? 10 : 0,
			},
			conditions,
		);
	}

	// Add to Hall of Fame?
	if (conditions) {
		addToHof(p, conditions, { forceHofNotification });
	}

	// Any remaining seasons on his contract won't be paid. Contracts owed by teams that released him are still owed.
	endContractEarly(p, {
		season: g.get("season"),
		phase: g.get("phase"),
	});
	delete p.contractDemand;

	p.tid = PLAYER.RETIRED;
	p.retiredYear = g.get("season");
	// (A year of daily progs ends where it is: he won't play it out. Its
	// ratings day by day go too: they're for players in the league.)
	delete p.dailyProgs;
	delete p.ratingsLog;
	p.injury = {
		type: "Healthy",
		gamesRemaining: 0,
	};
	p.numDaysFreeAgent = 0;
	p.gamesUntilTradable = 0;
	delete p.numPlayersTradedAwayNormalized;

	await player.checkJerseyNumberRetirement(p);
};

export default retire;
