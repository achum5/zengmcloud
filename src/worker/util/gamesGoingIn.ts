import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import type { Game, LiveGameGoingIn } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { nationalTagsPlayed } from "../views/nationalBroadcast.ts";
import { allStarSides, isAllStarRow } from "./allStarSides.ts";
import { liveScheduleRow } from "./liveGameGate.ts";
import { shrunkWinp } from "./getStrengthOfSchedule.ts";
import helpers from "./helpers.ts";

const colorsOf = async (tid: number) =>
	(isSchoolTid(tid)
		? await idb.cache.schools.get(sidOfTid(tid))
		: await idb.cache.teams.get(tid)
	)?.colors;

// How good a team is, by its record (a few games in, near .500): never its
// ratings, which a league may hide.
const goodness = (t: ReturnType<typeof liveScheduleRow>["teams"][number]) =>
	shrunkWinp(helpers.calcWinp(t), helpers.getTeamSeasonGp(t));

// What each of these games' teams went in with, for the header's live scores:
// their records before it (a playoff game's, their seeds), how good that makes
// them, their colors, and its network.
export const gamesGoingIn = async (
	games: Game[],
): Promise<Map<number, LiveGameGoingIn>> => {
	const national = await nationalTagsPlayed(games.map((game) => game.gid));
	const out = new Map<number, LiveGameGoingIn>();
	for (const game of games) {
		const [home, away] = liveScheduleRow(game).teams;
		const tag = national.get(game.gid);
		const recordOf = (t: typeof home) =>
			t.playoffs ? `No. ${t.playoffs.seed}` : helpers.formatRecord(t);
		const sides = isAllStarRow(game)
			? allStarSides(await idb.merged.allStars.get(game.season))
			: undefined;
		out.set(game.gid, {
			...(sides ? { sides, colors: [sides[0].colors, sides[1].colors] } : {}),
			...(home.tid >= 0 && away.tid >= 0
				? {
						colors: [await colorsOf(home.tid), await colorsOf(away.tid)],
						records: [recordOf(home), recordOf(away)],
						quality: (goodness(home) + goodness(away)) / 2,
					}
				: {}),
			...(tag ? { national: tag } : {}),
		});
	}
	return out;
};
