// News that comes from the middle of something - a free agent won, a trade
// offered - and not of what it changed (notifications.ts): sent to the room by
// this device, or taken by the league's own server, for when what it is of is
// saved (server/league.ts).

import { getSyncEngine } from "./engineHolder.ts";
import type { SyncNotification } from "./notifications.ts";

let taker: ((news: SyncNotification) => void) | undefined;

export const setNewsTaker = (take: typeof taker) => {
	taker = take;
};

// (Not waited on: what it's of must never hang on a push that isn't answered.
// A missed one is harmless, it can all be seen in the game.)
export const tellRoom = (news: SyncNotification) => {
	if (taker) {
		taker(news);
	} else {
		void getSyncEngine()
			?.publishNotification(news)
			.catch(() => {});
	}
};
