import { COLLEGE_HOF_AWARD } from "../../../common/college.ts";
import type { Conditions, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { league, player } from "../index.ts";

// THE COLLEGE HALL OF FAME (Alex's stage 24 card): BBGM's own Hall of Fame
// (player/retire.ts addToHof, the bar of player/madeHof.ts) on a college
// career, as it ends - to the draft, or out of eligibility. The same measure
// over his college lines, set against the college level's bar; inductees
// are flagged (p.collegeHof, as p.hof is the pros'), the induction on his
// award list, with the news.

export { COLLEGE_HOF_AWARD };

// Players whose college careers just ended (season.ts collegeSeasonEnd):
// the great ones go in. Their award lists change (the caller saves them).
export const inductCollegeHof = async (players: Player[]) => {
	await moveLegacyCollegeHof();
	for (const p of players) {
		player.addToHof(p, {} as Conditions, { level: "college" });
	}
};

// An older league file's (or a device on an older build's) list of
// inductees, the collegeHof game attribute before version 106: onto the
// players, and the list goes.
export const moveLegacyCollegeHof = async () => {
	const pids = g.get("collegeHof");
	if (pids === undefined) {
		return;
	}
	for (const pid of pids) {
		const p = await idb.merged.players.get(pid);
		if (p && p.collegeHof !== 1) {
			p.collegeHof = 1;
			await idb.cache.players.put(p);
		}
	}
	await league.setGameAttributes({ collegeHof: undefined });
};
