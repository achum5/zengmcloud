// Calls that the games being played live right now have a say in
// (worker/index.ts, callInServerLeague.ts).

import type { Conditions } from "../../../common/types.ts";
import { isPlayoffDayAdvanceCall } from "./actionLabels.ts";
import {
	liveGameHoldingDay,
	mateLiveCallFor,
	watchLiveBroadcast,
} from "./connect.ts";
import { syncDebugLog } from "./debugLog.ts";
import { isOwnGameSimCall } from "./ownGameSimGate.ts";
import { showRefusal } from "./refusals.ts";

// The very game a league-mate is simming live right now (both teams the
// room's, so it is this device's own game too): Watch joins their broadcast, in
// step with them, and Sim is refused - never a second playback here at this
// device's own pace. True: that's all there was to do.
export const joinedMatesGame = async (
	type: string,
	name: string,
	param: unknown,
	conditions: Conditions,
) => {
	const mateLive = isOwnGameSimCall(type, name)
		? mateLiveCallFor(name, param)
		: undefined;
	if (!mateLive) {
		return false;
	}
	syncDebugLog("api:guard-refused", { type, name, step: "mate-live" });
	if (mateLive.action === "join") {
		await watchLiveBroadcast(typeof param === "number" ? param : undefined);
	} else {
		showRefusal(
			{
				type: "error",
				text: `${mateLive.byName} is simming this game live. Watch it with them instead.`,
				persistent: true,
			},
			conditions,
			[type, name],
		);
	}
	return true;
};

// The playoffs wait for every game being played live: the next day's games, a
// series ending, the title - all worked out at a day's last tip-off - are not
// to be seen till its final (util/liveGameGate.ts). A single game (own, CPU,
// live) is not a day, so still goes.
export const whyWaitsForLiveGame = (type: string, name: string) => {
	const holding = isPlayoffDayAdvanceCall(type, name)
		? liveGameHoldingDay()
		: undefined;
	return (
		holding &&
		`${holding} is still being played. The league waits for its final.`
	);
};
