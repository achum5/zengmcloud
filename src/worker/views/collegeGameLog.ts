import { schoolTid } from "../../common/college.ts";
import { decodeBoxPlayer } from "../../common/collegeBox.ts";
import { COLLEGE_POSTSEASON_KINDS } from "../../common/collegeTypes.ts";
import { PLAYER_GAME_STATS } from "../../common/constants.ts";
import {
	getPlayerCollegeStats,
	getSchoolGames,
	getSchools,
} from "../core/collegeLevel/read.ts";
import { helpers } from "../util/index.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";

// The college level on a player's Game Log: his college games in a season,
// in the shape of the pro game log's rows, from the school's kept box scores
// (none for seasons past College Box Scores' "seasons kept", or with team
// totals only). Box score stats only: no blocks against or plus-minus.

const NUM_PERIODS = 2;

export const COLLEGE_GAME_LOG_STATS = PLAYER_GAME_STATS.all!.stats.filter(
	(stat) => stat !== "ba" && stat !== "pm",
);

// The seasons he played college games in, newest first.
export const collegeGameLogSeasons = async (pid: number) =>
	(await getPlayerCollegeStats(pid))
		.filter((row) => row.gp > 0)
		.map((row) => row.season)
		.reverse();

export const collegePlayerGameLog = async (pid: number, season: number) => {
	const line = (await getPlayerCollegeStats(pid)).find(
		(row) => row.season === season,
	);
	if (!line) {
		return [];
	}
	const sid = line.sid;
	const schools = await getSchools();
	const abbrev = (sid2: number) => schools.get(sid2)?.abbrev ?? "???";

	let won = 0;
	let lost = 0;
	let postWon = 0;
	let postLost = 0;

	const out = [];
	for (const game of await getSchoolGames(sid, season)) {
		const t0 = game.teams[0].sid === sid ? 0 : 1;
		const t1 = t0 === 0 ? 1 : 0;
		const us = game.teams[t0];
		const them = game.teams[t1];
		const win = game.won.sid === sid;
		const playoffs = COLLEGE_POSTSEASON_KINDS.has(game.kind);
		if (playoffs) {
			if (win) {
				postWon += 1;
			} else {
				postLost += 1;
			}
		} else if (win) {
			won += 1;
		} else {
			lost += 1;
		}

		const row = us.players?.find((r) => r[0] === pid);
		if (!row) {
			continue;
		}
		const decoded = decodeBoxPlayer(row);
		const processed = processPlayerStats(
			{ ...decoded, ba: 0, pm: 0 } as any,
			COLLEGE_GAME_LOG_STATS,
		);
		const stats: Record<string, number> = {};
		for (const stat of COLLEGE_GAME_LOG_STATS) {
			stats[stat] = processed[stat];
		}

		const overtimeText = helpers.overtimeText(game.overtimes, NUM_PERIODS);
		out.push({
			gid: game.gid,
			// (The home school is listed first; a neutral site is no road game.)
			away: t0 === 1 && !game.neutralSite,
			hasReplay: false,
			tid: schoolTid(sid),
			abbrev: abbrev(sid),
			oppTid: schoolTid(them.sid),
			oppAbbrev: abbrev(them.sid),
			result: `${win ? "W" : "L"} ${us.pts}-${them.pts}${
				overtimeText === "" ? "" : ` (${overtimeText})`
			}`,
			diff: us.pts - them.pts,
			playoffs,
			stats,
			injury: {
				type: decoded.injury ?? "Healthy",
				gamesRemaining: decoded.injury ? 1 : 0,
			},
			won: playoffs ? postWon : won,
			lost: playoffs ? postLost : lost,
			tied: 0,
			otl: 0,
			seed: undefined as number | undefined,
			oppSeed: undefined as number | undefined,
		});
	}
	return out;
};
