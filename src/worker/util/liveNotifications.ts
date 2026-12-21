// POP-UPS THAT WOULD GIVE AWAY A GAME STILL BEING PLAYED LIVE.
//
// A game is played in full at its tip-off, so its news - the win, an injury,
// a series it ended, a clinch it settled - is written then, and logEvent pops
// it up on the device that played it at once, wherever its user is in the
// app. While the game is still being played out live (liveGameGate.ts), such
// a pop-up waits, and goes up once the game is over: the same rule the News
// page follows (eventGivesAwayLiveGame). One that came out of this device's
// own live game, which its user is watching, is let go instead, as BBGM lets
// go what pops up on the live game page.

import {
	eventGivesAwayLiveGame,
	getLiveGate,
	liveEventCutoffs,
} from "./liveGameGate.ts";
import { liveSpoilerGids } from "./liveSpoilers.ts";
import g from "./g.ts";
import local from "./local.ts";

type HeldEvent = {
	eid?: number;
	text?: string;
	type: string;
	tids?: number[];
	season?: number;
};

type Held = {
	event: HeldEvent;
	// The league it's news of: gone once another one is open.
	lid: number | undefined;
	// This device's own live game when it was written.
	ownGid: number | undefined;
	show: () => void;
};

let held: Held[] = [];

// (Never more than a few days' worth.)
const MAX_HELD = 100;

// Whether this story gives a game still being played live away. Never
// throws: on trouble it is shown, as before.
const givesAway = async (event: HeldEvent) => {
	if (liveSpoilerGids().size === 0) {
		return false;
	}
	try {
		const gate = await getLiveGate();
		return eventGivesAwayLiveGame(event, gate, await liveEventCutoffs(gate));
	} catch (error) {
		console.error("Live game pop-up check failed", error);
		return false;
	}
};

// Shows the pop-up now, or holds it till the game it gives away is over.
export const showOrHoldNotification = async (
	event: HeldEvent,
	show: () => void,
) => {
	if (await givesAway(event)) {
		held.push({
			event,
			lid: g.get("lid"),
			ownGid: local.liveSimGid,
			show,
		});
		if (held.length > MAX_HELD) {
			held = held.slice(-MAX_HELD);
		}
		return;
	}
	show();
};

// Whenever the games held back change (sync/connect.ts recheckLiveSpoilers):
// the pop-ups that give nothing away any more go up, in the order they came.
export const releaseHeldNotifications = async () => {
	if (held.length === 0) {
		return;
	}
	const items = held;
	held = [];
	const still: Held[] = [];
	for (const item of items) {
		if (item.lid !== g.get("lid")) {
			continue;
		}
		if (await givesAway(item.event)) {
			still.push(item);
		} else if (item.ownGid === undefined) {
			item.show();
		}
	}
	// (Ahead of any held while these were looked at.)
	held = [...still, ...held];
};
