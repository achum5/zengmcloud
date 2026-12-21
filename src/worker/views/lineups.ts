import { getLiveGate } from "../util/liveGameGate.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	validateSeason,
	validateSeasonType,
	validateTeam,
} from "../util/processInputs.ts";
import { seasonLineups } from "../util/gameTimeline.ts";
import { lineupPictures } from "../util/lineupPictures.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { getSchoolGames } from "../core/collegeLevel/read.ts";

// A team's fives over a season, from the lineups each of its games kept (see
// util/gameTimeline.ts). Games from before the sim logged time have no
// minutes; games whose box scores are gone take their lineups with them.

const processInputs = (params: RouteParams<"lineups">) => {
	// A school too (the college level's Team menu).
	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	return {
		abbrev: isSchoolTid(tid)
			? (g.get("schoolInfoCache")?.[sidOfTid(tid)]?.abbrev ?? "???")
			: (g.get("teamInfoCache")[tid]?.abbrev ?? "???"),
		tid,
		season: validateSeason(params.season),
		playoffs: validateSeasonType(params.playoffs),
	};
};

export default defineView({
	id: "lineups",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		const { abbrev, tid, season, playoffs } = inputs;
		if (
			!(season === g.get("season") && updateEvents.has("gameSim")) &&
			season === prevInputs?.season &&
			tid === prevInputs?.tid &&
			playoffs === prevInputs?.playoffs &&
			!updateEvents.has("firstRun")
		) {
			return;
		}

		const inPlayoffs = (game: { playoffs?: boolean }) =>
			playoffs === "combined" || (playoffs === "playoffs") === !!game.playoffs;
		// (A school's are college games, saved as pro games.)
		// (Not one still being played live.)
		const { hidden } = await getLiveGate();
		const shown = (game: { gid: number }) => !hidden.has(game.gid);
		const games = isSchoolTid(tid)
			? (await getSchoolGames(sidOfTid(tid), season)).filter(
					(game) => inPlayoffs(game) && shown(game),
				)
			: await idb.merged.games.getAll(
					{ season },
					{
						filter: (game) =>
							(game.teams[0].tid === tid || game.teams[1].tid === tid) &&
							inPlayoffs(game) &&
							shown(game),
					},
				);

		const { names, lineups } = seasonLineups(games as any, tid);
		const pics = await lineupPictures(lineups.flatMap((line) => line.pids));
		// (In his team's uniform. Schools have none.)
		const t = isSchoolTid(tid)
			? await idb.cache.schools.get(sidOfTid(tid))
			: await idb.cache.teams.get(tid);

		return {
			abbrev,
			tid,
			season,
			playoffs,
			numGames: games.length,
			names,
			lineups,
			pics,
			colors: t?.colors,
			jersey: t && "jersey" in t ? t.jersey : undefined,
		};
	},
});
