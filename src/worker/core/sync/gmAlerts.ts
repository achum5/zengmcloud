import { FIRST_PICKS_AWAY, type GmAlerts } from "../../../common/gmAlerts.ts";
import type { OnlineGms } from "../../../common/onlineLeague.ts";

// What each GM of the open league wants to be told (common/gmAlerts.ts), as its
// room or its server has it.

let gms: OnlineGms = {};

export const setGmsToAlert = (now: OnlineGms) => {
	gms = now;
};

export const alertsOf = (tid: number): GmAlerts =>
	gms[tid]?.alerts ?? { picksAway: [...FIRST_PICKS_AWAY] };
