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

import { writingClockGames } from "./clockGames.ts";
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
	// The games it's news of, where it says nothing of them itself.
	gids?: number[];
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

// What a story is held against to see if it gives a game still being played
// live away. Undefined: no game is. Never throws: on trouble the story is
// shown, as before.
const lookForLive = async () => {
	if (liveSpoilerGids().size === 0) {
		return undefined;
	}
	try {
		const gate = await getLiveGate();
		return { gate, cutoffs: await liveEventCutoffs(gate) };
	} catch (error) {
		console.error("Live game pop-up check failed", error);
		return undefined;
	}
};
type Live = Awaited<ReturnType<typeof lookForLive>>;
const givesAway = (event: HeldEvent, live: Live) =>
	live !== undefined &&
	(event.gids?.some((gid) => live.gate.hidden.has(gid)) ||
		eventGivesAwayLiveGame(event, live.gate, live.cutoffs));

// The games that were live when the ones held were last gone through.
let heldFor: string | undefined;
const liveNow = () => [...liveSpoilerGids()].sort((a, b) => a - b).join(",");

// Shows the pop-up now, or holds it till the game it gives away is over.
export const showOrHoldNotification = async (
	event: HeldEvent,
	show: () => void,
) => {
	// (While results of games on the league's clock are being written, whose
	// news it is can't be told yet: looked at once they are.)
	const writing = writingClockGames();
	if (writing || givesAway(event, await lookForLive())) {
		held.push({
			event,
			lid: g.get("lid"),
			ownGid: local.liveSimGid,
			show,
		});
		if (held.length > MAX_HELD) {
			held = held.slice(-MAX_HELD);
		}
		if (writing) {
			heldFor = undefined;
		}
		return;
	}
	show();
};

// Whenever the games held back change (sync/connect.ts recheckLiveSpoilers):
// the pop-ups that give nothing away any more go up, in the order they came.
export const releaseHeldNotifications = async () => {
	const now = liveNow();
	if (held.length === 0 || heldFor === now || writingClockGames()) {
		return;
	}
	heldFor = now;
	const items = held;
	held = [];
	const still: Held[] = [];
	const live = await lookForLive();
	for (const item of items) {
		if (item.lid !== g.get("lid")) {
			continue;
		}
		if (givesAway(item.event, live)) {
			still.push(item);
		} else if (item.ownGid === undefined) {
			item.show();
		}
	}
	// (Ahead of any held while these were looked at.)
	held = [...still, ...held];
};
