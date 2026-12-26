import { sidOfTid } from "../../../common/college.ts";
import { settleFace } from "../../util/face.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { giveHomeStates } from "./homeStates.ts";
import { leaveCollege } from "./portal.ts";
import { logPortalMove, logWalkOn } from "./events.ts";
import { ROSTER_MAX } from "./recruiting.ts";
import { calibrateClass, genFreshman, placeClass } from "./setup.ts";

// THE COLLEGE LEAGUE'S ROSTER LIMITS, for BBGM's check before each game
// (team/checkRosterSizes.ts), which treats a school as it does a CPU team:
// over the limit, the players worth least leave; short, it fills up. Only the
// league differs: a school's limit is real D1's 15 (every roster is built to
// 14 - setup.ts ROSTER_SIZE), it carries at least 13, as a pro team does by
// default, a player it lets go leaves college basketball (he quits) rather
// than becoming a free agent, and it fills with walk-ons rather than free
// agents. A school's coach has no release or walk-on signing, so his school
// is kept within the limits the same way.
export const SCHOOL_MAX_ROSTER_SIZE = ROSTER_MAX;
export const SCHOOL_MIN_ROSTER_SIZE = 13;

// Let go by his school.
export const releaseFromSchool = async (p: Player) => {
	if (p.school) {
		await logPortalMove(p, p.school.sid, "released");
	}
	await leaveCollege(p, "quit", g.get("season"));
};

// A walk-on onto a school's roster now: a freshman from the bottom of a
// class, as the preseason fills a short roster (season.ts).
export const addSchoolWalkOn = async (tid: number) => {
	const season = g.get("season");
	const sid = sidOfTid(tid);
	const p = await genFreshman(season, 0);
	await calibrateClass([p], 0, true);
	giveHomeStates([p]);
	placeClass([p], [{ sid, prestige: 0 }], new Map([[sid, 1]]), season);
	await player.updateValues(p as Player);
	const pid = await idb.cache.players.add(p);
	settleFace(p);
	await logWalkOn(p, pid, sid, season);
};
