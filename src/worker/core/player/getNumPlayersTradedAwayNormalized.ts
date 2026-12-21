import type { TeamSeasonWithoutKey } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import g from "../../util/g.ts";
import { TRADE_MOOD_WEIGHTS } from "../../../common/tradeMood.ts";

export const getNumPlayersTradedAwayNormalized = (
	teamSeasons: TeamSeasonWithoutKey[],
	season: number,
) => {
	let numPlayersTradedAwayNormalized = 0;
	for (const teamSeason of teamSeasons) {
		// 0 this season, 1 last season, 2 the season before
		const weight = TRADE_MOOD_WEIGHTS[season - teamSeason.season];
		if (weight !== undefined) {
			numPlayersTradedAwayNormalized +=
				teamSeason.numPlayersTradedAway * weight;
		}
	}

	return numPlayersTradedAwayNormalized;
};

export const getNumPlayersTradedAwayNormalizedAll = async () => {
	const season = g.get("season");
	const numPlayersTradedAwayNormalized: Record<number, number> = {};

	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[season - 2], [season, "Z"]],
	);
	const teamSeasonsByTid = Object.groupBy(teamSeasons, (row) => row.tid);

	const teams = await idb.cache.teams.getAll();
	for (const t of teams) {
		if (t.disabled) {
			continue;
		}

		numPlayersTradedAwayNormalized[t.tid] = getNumPlayersTradedAwayNormalized(
			teamSeasonsByTid[t.tid] ?? [],
			season,
		);
	}

	return numPlayersTradedAwayNormalized;
};
