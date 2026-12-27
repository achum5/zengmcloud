import type { Player } from "../../common/types.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import { g } from "./index.ts";

// A PLAYER IN A TEAM'S UNIFORM, AS HE WORE IT: today's if he is on the team
// today, or else the one it had the last season he played for it - a man long
// retired is never in a jersey made after his time. `season`: as of then (a
// story about him from that season). The colors and jersey, and whose and when
// they are, for his face (see PlayerPicture).
export const playerLook = async (
	p: Pick<Player, "tid" | "stats" | "retiredYear">,
	tid: number | undefined,
	season = g.get("season"),
): Promise<{
	colors?: [string, string, string];
	jersey?: string;
	tid?: number;
	season?: number;
}> => {
	if (tid === undefined || tid < 0) {
		return {};
	}
	const here =
		season < g.get("season") ? p.retiredYear >= season : p.tid === tid;
	const worn = here
		? season
		: (p.stats.findLast((ps) => ps.tid === tid && ps.season <= season)
				?.season ?? season);
	const look = await getTeamInfoBySeason(tid, worn);
	return look
		? { colors: look.colors, jersey: look.jersey, tid, season: worn }
		: {};
};
