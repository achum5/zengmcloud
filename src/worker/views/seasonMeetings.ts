import { idb } from "../db/index.ts";
import getWinner from "../../common/getWinner.ts";

// TWO TEAMS' REGULAR SEASON THAT YEAR: the games between them (box scores
// kept, none hidden by a league mate's live game), and the record between
// them from the head-to-head table, which outlives the box scores - from
// home's side. (A playoff series' page, an upcoming game's quick look.)
export const seasonMeetings = async (
	season: number,
	homeTid: number,
	awayTid: number,
	hidden?: ReadonlySet<number>,
) => {
	const pair = [homeTid, awayTid];
	const meetings = (
		await idb.merged.games.getAll(
			{ season },
			{
				map: (game) =>
					!game.playoffs &&
					game.won &&
					game.lost &&
					!hidden?.has(game.gid) &&
					pair.includes(game.teams[0].tid) &&
					pair.includes(game.teams[1].tid)
						? {
								gid: game.gid,
								day: game.day,
								date: game.date,
								overtimes: game.overtimes,
								numPeriods: game.numPeriods,
								teams: [
									{ tid: game.teams[0].tid, pts: game.teams[0].pts },
									{ tid: game.teams[1].tid, pts: game.teams[1].pts },
								] as const,
								winner: getWinner(game.teams),
							}
						: undefined,
			},
		)
	)
		.filter((game) => game !== undefined)
		.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid);

	let seasonRecord: { won: number; lost: number; tied: number } | undefined;
	const headToHead = await idb.merged.headToHeads.get(season);
	if (headToHead) {
		const lo = Math.min(homeTid, awayTid);
		const hi = Math.max(homeTid, awayTid);
		const info = headToHead.regularSeason[lo]?.[hi];
		if (info) {
			const won = info.won + info.otw;
			const lost = info.lost + info.otl;
			seasonRecord =
				lo === homeTid
					? { won, lost, tied: info.tied }
					: { won: lost, lost: won, tied: info.tied };
		}
	}

	return { meetings, seasonRecord };
};
