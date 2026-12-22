import type { LocalBroadcasts } from "../../../common/scoreBug.ts";

// A GAME ON ITS TEAMS' OWN BROADCASTS (see LocalBroadcasts): whose this device
// watches it on, picked under the gear - for that game only, big or small.
const picks = new Map<number, number>();

export const pickBroadcast = (gid: number, tid: number) => {
	picks.set(gid, tid);
};

export const broadcastOf = (boxScore: any) => {
	const local: LocalBroadcasts | undefined =
		__SPORT === "basketball" ? boxScore?.localBroadcasts : undefined;
	const gid: number | undefined = boxScore?.gid;
	if (!local || gid === undefined) {
		return undefined;
	}
	const tid = picks.get(gid) ?? local.tid;
	return {
		...local,
		gid,
		tid,
		// (Undefined: the one it is on already, its own.)
		scoreBug:
			tid === local.tid
				? undefined
				: local.bugs.find((bug) => bug.tid === tid)?.scoreBug,
	};
};
