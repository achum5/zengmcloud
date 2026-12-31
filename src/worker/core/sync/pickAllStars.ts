import { changeTracker } from "../../db/changeTracker.ts";
import { idb } from "../../db/index.ts";
import { PHASE } from "../../../common/constants.ts";
import { g, lock, toUI } from "../../util/index.ts";
import { allStar } from "../index.ts";
import { beforeSim } from "./afterActionHook.ts";
import { simmedByServer } from "./leagueServer.ts";
import type { SyncEngineV2 } from "./v2/engine.ts";

// THE ALL-STARS, WHEN A LEAGUE MATE'S OWN GAME WAS THE LAST ONE BEFORE THEIRS.
// Nothing happened on the device in charge of simming that they could go out
// with (afterAction.ts), so it picks them as a change of its own, once the
// league has got to them there.

let lookedAt: string | undefined;
let picking = false;

export const pickAllStars = async (engine: SyncEngineV2) => {
	const phase = g.get("phase");
	if (
		picking ||
		!engine.isAuthority() ||
		!engine.isCaughtUp() ||
		simmedByServer() ||
		(phase !== PHASE.REGULAR_SEASON && phase !== PHASE.AFTER_TRADE_DEADLINE) ||
		changeTracker.midway() ||
		lock.get("newPhase")
	) {
		return;
	}
	const now = `${g.get("lid")}:${engine.getPersistedSeq()}`;
	if (lookedAt === now) {
		return;
	}
	picking = true;
	try {
		if (
			(await allStar.nextGameIsAllStar()) &&
			!(await idb.cache.allStars.get(g.get("season")))
		) {
			await beforeSim(["main", "pickAllStars"], allStar.pickWhenNext);
			await toUI("realtimeUpdate", [
				["gameSim", "allStarDunk", "allStarThree"],
			]);
		}
		lookedAt = now;
	} finally {
		picking = false;
	}
};
