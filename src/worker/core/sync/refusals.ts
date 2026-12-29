// How a call that wasn't done says so (worker/index.ts).

import { NotDone } from "../../../common/notDone.ts";
import type { Conditions } from "../../../common/types.ts";
import { logEvent } from "../../util/index.ts";

// Calls that nobody has to have pressed anything for: a page's own, and what
// auto play makes.
const ON_ITS_OWN = new Set([
	"actions.simTips",
	"main.notifyNightWaits",
	"main.dunkSimNext",
	"main.reportUnsyncedDays",
	"main.saveReplayShots",
	"main.sportsbookSettle",
	"main.threeSimNext",
]);

export const madeOnItsOwn = (type: string, name: string) =>
	type === "playMenu" || ON_ITS_OWN.has(`${type}.${name}`);

export const NO_CONNECTION =
	"No connection to the league, so this wasn't done. Try again in a moment.";

export const OPENED_AGAIN =
	"This league is open somewhere else on this device, so this wasn't done.";

// A refusal's message: not a saved event - logEvent throws for want of pids or
// tids before anything shows, and the person who pressed the button sees
// nothing at all.
//
// The same one once in half a minute for the calls above, which come again and
// again, and for what isn't about one call. Somebody's own is told each time: a
// second change turned away for the same reason as the first said nothing, and
// looked done (12-28).
const refusalShownAt = new Map<string, number>();
export const showRefusal = (
	event: { type: "error" | "info"; text: string; persistent: boolean },
	conditions: Conditions,
	// What was turned away, where something was.
	call?: [type: string, name: string],
) => {
	const now = Date.now();
	const quietMs = call && !madeOnItsOwn(...call) ? 1_000 : 30_000;
	if (now - (refusalShownAt.get(event.text) ?? -Infinity) < quietMs) {
		return;
	}
	refusalShownAt.set(event.text, now);
	void logEvent({ ...event, saveToDb: false }, conditions);
};

// How a call with an answer of its own says no: what its own screen shows then.
const TURNED_DOWN: Record<string, (text: string) => unknown> = {
	"main.acceptContractNegotiation": (text) => text,
	"main.reSignAll": (text) => text,
	"main.releasePlayer": (text) => text,
	"main.revertTrade": (text) => text,
	"main.revertTransaction": (text) => text,
	"main.proposeTrade": (text) => ({ accepted: false, message: text }),
	// Auto play asking whether it may sim: no, and why. (Thrown at it, it ended
	// its schedule for good: one bad moment on the line, 12-29.)
	"main.getAutoSimSafety": (text) => ({ safe: false, reason: text }),
};

// What the call gives back instead. Any other one isn't done, and whoever asked
// for it hears so (common/notDone.ts); what nobody pressed anything for is only
// told of.
export const turnDown = (
	type: string,
	name: string,
	text: string,
	conditions: Conditions,
) => {
	const answer = TURNED_DOWN[`${type}.${name}`];
	if (answer) {
		return answer(text);
	}
	if (!madeOnItsOwn(type, name)) {
		throw new NotDone(text);
	}
	showRefusal({ type: "error", text, persistent: true }, conditions, [
		type,
		name,
	]);
};
