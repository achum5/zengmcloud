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
import { isSchoolTid, schoolTid, sidOfTid } from "../../common/college.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../../common/collegeTypes.ts";
import { decodeBoxTeam } from "../../common/collegeBox.ts";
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

// A school's fives, from its college games that kept who was on the floor
// (full box scores, collegeLevel/sim.ts).
const schoolLineups = async (
	abbrev: string,
	tid: number,
	season: number,
	playoffs: "playoffs" | "regularSeason" | "combined",
) => {
	const games = (await getSchoolGames(sidOfTid(tid), season))
		.filter(
			(game) =>
				playoffs === "combined" ||
				(playoffs === "playoffs") === COLLEGE_POSTSEASON_KINDS.has(game.kind),
		)
		.map((game) => ({
			...game.flow,
			teams: game.teams.map((t) => ({
				tid: schoolTid(t.sid),
				players: (decodeBoxTeam(t).players ?? []).map((p) => ({
					pid: p.pid,
					name: p.name,
				})),
			})),
		}));
	const { names, lineups } = seasonLineups(games as any, tid);
	const pics = await lineupPictures(lineups.flatMap((line) => line.pids));
	const school = await idb.cache.schools.get(sidOfTid(tid));
	return {
		abbrev,
		tid,
		season,
		playoffs,
		numGames: games.length,
		names,
		lineups,
		pics,
		colors: school?.colors,
		jersey: undefined,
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

		if (isSchoolTid(tid)) {
			return schoolLineups(abbrev, tid, season, playoffs);
		}

		const games = await idb.merged.games.getAll(
			{ season },
			{
				filter: (game) =>
					(game.teams[0].tid === tid || game.teams[1].tid === tid) &&
					(playoffs === "combined" ||
						(playoffs === "playoffs") === !!game.playoffs),
			},
		);

		const { names, lineups } = seasonLineups(games as any, tid);
		const pics = await lineupPictures(lineups.flatMap((line) => line.pids));
		// (In his team's uniform.)
		const t = await idb.cache.teams.get(tid);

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
			jersey: t?.jersey,
		};
	},
});
