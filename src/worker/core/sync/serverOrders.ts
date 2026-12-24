// An order on its way to a league's server, from inside the league
// (leagueServer.ts) or from its door (roomDoor.ts), and the answer back.

import {
	ORDER_GOOD_FOR_MS,
	type OrderAnswer,
	type SentOrder,
} from "../../../common/leagueServer.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { SyncTransport } from "./types.ts";

// (Its message is what is said.)
export class NotSent extends Error {}

const LOOK_FOR_ANSWER_MS = 5000;
const LONGEST_PAUSE_MS = 8000;

export type OrderLine = Required<
	Pick<SyncTransport, "subscribeOrderAnswer" | "fetchOrderAnswer">
> & {
	send: (id: string) => Promise<SentOrder>;
	wake: (url: string) => Promise<boolean>;
	// Where it's called, while there is one to call.
	url: () => string | undefined;
};

const pause = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

// Calls it till it has come: one just made turns every call away for its first
// minute.
export const wakeServer = async (
	{ wake, url }: Pick<OrderLine, "wake" | "url">,
	till: number,
	noNeed: () => boolean = () => false,
) => {
	for (
		let wait = 500;
		Date.now() < till;
		wait = Math.min(wait * 2, LONGEST_PAUSE_MS)
	) {
		const at = url();
		if (at === undefined || noNeed()) {
			return;
		}
		try {
			if (await wake(at)) {
				return;
			}
		} catch (error) {
			syncDebugLog("server:wake-failed", { error: String(error) });
		}
		await pause(wait);
	}
};

export const sendToServer = async (line: OrderLine): Promise<OrderAnswer> => {
	let sent: SentOrder;
	try {
		sent = await line.send(crypto.randomUUID());
	} catch (error) {
		syncDebugLog("server:ask-failed", { error: String(error) });
		return {
			ok: false,
			lost: true,
			why:
				error instanceof NotSent
					? error.message
					: (error as { code?: unknown }).code === "permission-denied"
						? "The league's server didn't take that. Try again in a minute."
						: "Couldn't reach the league's server. Check your connection and try again in a moment.",
		};
	}

	const { promise, resolve } = Promise.withResolvers<OrderAnswer>();
	let answered = false;
	void promise.then(() => {
		answered = true;
	});
	const unsubscribe = line.subscribeOrderAnswer(sent, resolve);
	// (A listener can stop without a word.)
	const looking = setInterval(() => {
		line.fetchOrderAnswer(sent).then(
			(answer) => {
				if (answer) {
					resolve(answer);
				}
			},
			() => {},
		);
	}, LOOK_FOR_ANSWER_MS);
	// (From then on it is turned down, should the server come after all.)
	const givingUp = setTimeout(() => {
		resolve({
			ok: false,
			lost: true,
			why: "The league's server isn't answering. Try again in a few minutes.",
		});
	}, ORDER_GOOD_FOR_MS + LOOK_FOR_ANSWER_MS);
	void wakeServer(line, Date.now() + ORDER_GOOD_FOR_MS, () => answered);
	try {
		return await promise;
	} finally {
		unsubscribe();
		clearInterval(looking);
		clearTimeout(givingUp);
	}
};
