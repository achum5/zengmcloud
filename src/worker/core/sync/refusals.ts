// How a call that wasn't done says so (worker/index.ts).

import type { Conditions } from "../../../common/types.ts";
import { logEvent } from "../../util/index.ts";

// A refusal's message: not a saved event - logEvent throws for want of pids or
// tids before anything shows, and the person who pressed the button sees
// nothing at all - and the same one once in half a minute: a reconnect turns
// away every call the screen makes on its own, several at once.
const refusalShownAt = new Map<string, number>();
export const showRefusal = (
	event: { type: "error" | "info"; text: string; persistent: boolean },
	conditions: Conditions,
) => {
	const now = Date.now();
	if (now - (refusalShownAt.get(event.text) ?? -Infinity) < 30_000) {
		return;
	}
	refusalShownAt.set(event.text, now);
	void logEvent({ ...event, saveToDb: false }, conditions);
};

// How each call that moves players says no: what its own screen shows then. Any
// other one gets a message.
const TURNED_DOWN: Record<string, (text: string) => unknown> = {
	"main.acceptContractNegotiation": (text) => text,
	"main.reSignAll": (text) => text,
	"main.releasePlayer": (text) => text,
	"main.revertTrade": (text) => text,
	"main.revertTransaction": (text) => text,
	"main.proposeTrade": (text) => ({ accepted: false, message: text }),
};

// What the call gives back instead (and undefined, once it has been said).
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
	showRefusal({ type: "error", text, persistent: true }, conditions);
};
