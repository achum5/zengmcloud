import { g } from "../../util/index.ts";
import { getClockDay } from "../game/clockDay.ts";
import getSchedule from "../season/getSchedule.ts";
import { syncDebugLog } from "./debugLog.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { scheduleGlance } from "./glance.ts";

// A playoff night has got to its end on the league's clock, and waits for the
// users who have their own game still to play (common/leagueClock.ts
// ClockWaits): each of them is told, on their phone, by the device in charge
// of simming. Once a game, whichever devices were in charge along the way.
export const notifyNightWaits = async (key: string) => {
	const day = await getClockDay();
	const engine = getSyncEngine();
	if (!engine || day?.key !== key || !day.waits) {
		return;
	}
	// (The next sim has no time of its own any more.)
	scheduleGlance();

	const waiting = new Set(day.waits.tids);
	const teams = g.get("teamInfoCache");
	for (const { gid, homeTid, awayTid } of await getSchedule(true)) {
		const targetTids = [awayTid, homeTid].filter((tid) => waiting.has(tid));
		if (targetTids.length === 0) {
			continue;
		}
		const title = `${teams[awayTid]?.abbrev} @ ${teams[homeTid]?.abbrev}`;
		try {
			await engine.publishNotification({
				title,
				body: "The league is waiting for your game.",
				targetTids,
				path: "daily_schedule",
				onceId: `nightWaits-${g.get("season")}-${gid}`,
				post: {
					title,
					body: "The league is waiting for this game.",
					asks: targetTids,
				},
			});
			syncDebugLog("nightWaits:notified", { gid, targetTids });
		} catch (error) {
			// (The header says it too, on every device.)
			syncDebugLog("nightWaits:notify-failed", { gid, error });
		}
	}
};
