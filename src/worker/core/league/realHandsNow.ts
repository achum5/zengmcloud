import { PLAYER } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { toUI } from "../../util/toUI.ts";
import { putRealHand, realHandOf } from "./realHand.ts";

// EVERY REAL PLAYER IN THE LEAGUE GIVEN HIS REAL SHOOTING HAND, NOW (League
// Settings' button - see RealHandsApply): active, retired or still to be
// drafted. A hand picked in Customize Player stays over it, and saved replays
// keep theirs.

// Whether the league has any real players (the button shows when it does).
export const realHandsListed = async (): Promise<boolean> =>
	(await idb.cache.players.getAll()).some(
		(p) => realHandOf(p.srID) !== undefined,
	);

// How many real players there are, and how many of them are left-handed.
export const applyRealHandsNow = async (): Promise<{
	players: number;
	lefties: number;
}> => {
	const players = [
		...(await idb.merged.players.getAll({ activeAndRetired: true })),
		...(await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)),
	].filter((p) => realHandOf(p.srID) !== undefined);

	let changed = false;
	for (const p of players) {
		if (putRealHand(p)) {
			await idb.cache.players.put(p);
			changed = true;
		}
	}
	if (changed) {
		await toUI("realtimeUpdate", [["playerMovement"]]);
	}

	return {
		players: players.length,
		lefties: players.filter((p) => p.hand === "L").length,
	};
};
