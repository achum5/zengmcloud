import type {
	Awards,
	Conditions,
	GameAttributesLeague,
	TeamFiltered,
} from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { idb } from "../../db/index.ts";
import { processAwards } from "./processAwards.ts";
import {
	getAwardsByPlayer,
	getLeagueLeaderAwards,
	type PlayerAwardAs,
	updatePlayerAwards,
} from "./awardsByPlayer.ts";
import type { AwardsLevel } from "./level.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../../util/orderTeams.ts";
import {
	keepSeriesWinnersOnly,
	leaderAwardCategories,
} from "../../../common/awards.ts";
import { team } from "../index.ts";

const teamAwards = async (
	teamsUnsorted: TeamFiltered<
		["tid"],
		typeof ORDER_TEAMS_SEASON_ATTRS,
		typeof ORDER_TEAMS_STATS,
		number
	>[],
) => {
	const teams = await orderTeams(teamsUnsorted, teamsUnsorted);
	if (!teams[0]) {
		throw new Error("No teams found");
	}

	const bestRecord = teams[0].tid;

	const bestRecordConfs: Record<number, number> = {};
	for (const conf of g.get("confs", "current")) {
		const teamsConf = await orderTeams(
			teams.filter((t2) => t2.seasonAttrs.cid === conf.cid),
			teams,
		);
		const t = teamsConf[0];
		if (t) {
			bestRecordConfs[conf.cid] = t.tid;
		}
	}

	const bestRecordDivs: Record<number, number> = {};
	for (const div of g.get("divs", "current")) {
		const teamsDiv = await orderTeams(
			teams.filter((t2) => t2.seasonAttrs.did === div.did),
			teams,
		);
		const t = teamsDiv[0];
		if (t) {
			bestRecordDivs[div.did] = t.tid;
		}
	}

	return {
		bestRecord,
		bestRecordConfs,
		bestRecordDivs,
	};
};

const NUM_PLAYERS_TO_STORE_PER_INDIVIDUAL_AWARD = 5;

// Another league's season (the college level's, collegeLevel/awards.ts): its
// awards, its teams' best records, how its players' own lists keep what they
// win and where its row goes. No league leader awards there.
export type AwardsLeague = {
	level: AwardsLevel;
	season: number;
	awards: GameAttributesLeague["awards"];
	bestRecords: Pick<
		Awards,
		"bestRecord" | "bestRecordConfs" | "bestRecordDivs"
	>;
	playerAwardAs: PlayerAwardAs;
	put: (row: Awards) => Promise<unknown>;
};

export const doAwards = async (
	conditions: Conditions,
	league?: AwardsLeague,
) => {
	const season = league ? league.season : g.get("season");

	let bestRecords;
	if (league) {
		bestRecords = league.bestRecords;
	} else {
		const teams = await team.getFormattedAll({
			attrs: ["tid"],
			seasonAttrs: ORDER_TEAMS_SEASON_ATTRS,
			stats: ORDER_TEAMS_STATS,
			season,
			showNoStats: true,
		});
		bestRecords = await teamAwards(teams);
	}

	const { players, realizedAwards } = await processAwards({
		awards: league ? league.awards : g.get("awards"),
		numPlayersPerIndividualAward: NUM_PLAYERS_TO_STORE_PER_INDIVIDUAL_AWARD,
		season,
		statOverridesByMatchup: undefined,

		// For getLeagueLeaderAwards
		extraStatRanges: league ? [] : ["regularSeason"],
		extraStats: league ? [] : leaderAwardCategories.map((row) => row.stat),
		level: league?.level,
	});
	const flatRealizedAwards = keepSeriesWinnersOnly(realizedAwards.flat());

	const awardsByPlayer = [
		...getAwardsByPlayer(flatRealizedAwards, players),
		...(league ? [] : await getLeagueLeaderAwards(players, season)),
	];

	await updatePlayerAwards({
		awardsToDelete: [],
		awardsToSave: awardsByPlayer,
		logEventInfo: {
			conditions,
		},
		season,
		playerAwardAs: league?.playerAwardAs,
	});

	const awards = {
		season,
		...bestRecords,
		awards: flatRealizedAwards,
	};
	if (league) {
		await league.put(awards);
	} else {
		await idb.cache.awards.put(awards);
	}
};
