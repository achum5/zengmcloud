import fastDeepEqual from "fast-deep-equal";
import { idb } from "../db/index.ts";
import { realGearOf, type RealGear } from "../../common/realGear.ts";

// THE REAL GEAR REAL TEAM INFO LISTS (see common/realGear.ts), put on in a
// real players league: on each player it names, what he wore season by
// season (Player.realGear) - a player it doesn't name wears his own. Put on
// as its teams' looks are: in a new real players league, each new season,
// and by Apply Team Info. Nothing listed: the league's is left as it is.
// True: anything changed.
export const applyRealGear = async (
	gear: RealGear | undefined,
): Promise<boolean> => {
	if (gear === undefined) {
		return false;
	}
	let changed = false;
	for (const p of await idb.cache.players.getAll()) {
		const realGear = realGearOf(gear, p.srID);
		if (fastDeepEqual(realGear, p.realGear)) {
			continue;
		}
		if (realGear) {
			p.realGear = realGear;
		} else {
			delete p.realGear;
		}
		await idb.cache.players.put(p);
		changed = true;
	}
	return changed;
};
