// A LEAGUE WITH A SERVER OF ITS OWN, from a device's side
// (common/leagueServer.ts says what that is, server/ is the server).
//
// On a commissioner's device everything the device in charge of simming may do
// is there to press, and what is pressed goes to the server (worker/index.ts).
// Any device wakes it when it may have been waiting for something done here.

import {
	ORDER_GOOD_FOR_MS,
	SERVER_LID,
	type CommissionerAutoPlay,
	type CommissionerCall,
	type LeagueServer,
	type OrderAnswer,
	type Said,
} from "../../../common/leagueServer.ts";
import type { Conditions } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import {
	g,
	local,
	lock,
	logEvent,
	toUI,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { isPlayoffDayAdvanceCall } from "./actionLabels.ts";
import { waitForCatchUp } from "./catchUpWait.ts";
import { isPhaseLanding } from "./changeset.ts";
import { syncDebugLog } from "./debugLog.ts";
import { capDraftReadyForOnePick } from "./draftReady.ts";
import { getSyncEngine } from "./engineHolder.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";
import { consumeCrossingNextSimStop } from "./tradeDeadlineGate.ts";
import type { SyncTransport } from "./types.ts";

// (A document in the room holds 1 MiB.)
const LONGEST_ASK = 900_000;
const LOOK_FOR_ANSWER_MS = 5000;
const LONGEST_PAUSE_MS = 8000;
// What stopped a sim is still worth saying this long after.
const STOPPED_IS_NEWS_MS = 24 * 60 * 60_000;

let transport: SyncTransport | undefined;
let commissionerKey: string | undefined;
let simsAsked = 0;
// It's known to have one, from before the room has said so.
let expected = false;

export const setupLeagueServer = (
	next: SyncTransport,
	key: string | undefined,
	expect = false,
) => {
	transport = next;
	commissionerKey = key;
	expected = expect;
};

export const setCommissionerKey = (key: string) => {
	commissionerKey = key;
};

export const leagueServer = (): LeagueServer | undefined =>
	getSyncEngine()?.getAuthority()?.server;

// Nobody sims this league but its server, whether or not that is up yet.
export const simmedByServer = () => expected || leagueServer() !== undefined;

export const isCommissioner = () =>
	commissionerKey !== undefined && leagueServer() !== undefined;

// Shown, and may press, what goes with being in charge of simming.
export const inChargeHere = () =>
	getSyncEngine()?.isAuthority() === true || isCommissioner();

// The sim the server is part way through (or about to start on) is shown to
// its commissioners as one running here would be: the status, Stop in the
// menu, the logo.
const showDoing = async () => {
	const doing = isCommissioner()
		? (leagueServer()?.simming ??
			(simsAsked > 0 ? "Waiting for the league's server..." : undefined))
		: undefined;
	if (doing !== local.serverDoing) {
		const menu = (doing === undefined) !== (local.serverDoing === undefined);
		local.serverDoing = doing;
		await updateStatus();
		if (menu) {
			await lock.updateWorkerBusy();
			await updatePlayMenu();
		}
	}
};

export const teardownLeagueServer = () => {
	transport = undefined;
	commissionerKey = undefined;
	simsAsked = 0;
	expected = false;
	void showDoing().catch(console.error);
};

const say = async ({ text, type, persistent }: Said, conditions?: Conditions) =>
	logEvent(
		{
			type: type as "info",
			text: atHome(text),
			persistent,
			saveToDb: false,
		},
		conditions,
	);

// The server's links, to the league as it is here.
const atHome = (text: string) =>
	text.replaceAll(`/l/${SERVER_LID}/`, `/l/${g.get("lid")}/`);

// A sim nobody was looking at ended early: each commissioner's device says so
// once.
const sayStopped = async (stopped: NonNullable<LeagueServer["stopped"]>) => {
	if (stopped.at < Date.now() - STOPPED_IS_NEWS_MS) {
		return;
	}
	const league = await idb.meta.get("leagues", g.get("lid")!);
	if (!league || (league.syncServerStopped ?? 0) >= stopped.at) {
		return;
	}
	league.syncServerStopped = stopped.at;
	await idb.meta.put("leagues", league);
	await say({ ...stopped, persistent: true });
};

// (Told of every change of who is in charge of simming.)
export const leagueServerChanged = async () => {
	if (leagueServer() && !expected) {
		expected = true;
		const league = await idb.meta.get("leagues", g.get("lid")!);
		if (league) {
			league.syncServer = true;
			await idb.meta.put("leagues", league);
		}
	}
	await showDoing();
	const stopped = leagueServer()?.stopped;
	if (stopped && isCommissioner()) {
		await sayStopped(stopped);
	}
};

const pause = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

// Calls it till it has come: one just made turns every call away for its first
// minute.
const wake = async (till: number, noNeed: () => boolean = () => false) => {
	for (
		let wait = 500;
		Date.now() < till;
		wait = Math.min(wait * 2, LONGEST_PAUSE_MS)
	) {
		const url = leagueServer()?.url;
		if (url === undefined || noNeed()) {
			return;
		}
		try {
			if (await transport?.wakeServer?.(url)) {
				return;
			}
		} catch (error) {
			syncDebugLog("server:wake-failed", { error: String(error) });
		}
		await pause(wait);
	}
};

// Something it may have been waiting for - a roster put right, a ready-up - is
// in the room.
let waking = false;
export const wakeIfWaiting = () => {
	if (leagueServer()?.waiting && !waking) {
		waking = true;
		void wake(Date.now() + 30_000).finally(() => {
			waking = false;
		});
	}
};

const ask = async (name: string, param: unknown): Promise<OrderAnswer> => {
	const asked = transport;
	if (!asked?.sendOrder || !asked.subscribeOrderAnswer) {
		return { ok: false, why: "Not connected to the league's server." };
	}
	const id = crypto.randomUUID();
	try {
		await asked.sendOrder(id, {
			tid: g.get("userTid"),
			name,
			param,
			key: commissionerKey,
		});
	} catch (error) {
		syncDebugLog("server:ask-failed", { name, error: String(error) });
		return {
			ok: false,
			why: "Couldn't reach the league's server. Check your connection and try again in a moment.",
		};
	}

	const { promise, resolve } = Promise.withResolvers<OrderAnswer>();
	let answered = false;
	void promise.then(() => {
		answered = true;
	});
	const unsubscribe = asked.subscribeOrderAnswer(id, resolve);
	// (A listener can stop without a word.)
	const looking = setInterval(() => {
		asked.fetchOrderAnswer?.(id).then(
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
			why: "The league's server isn't answering. Try again in a few minutes.",
		});
	}, ORDER_GOOD_FOR_MS + LOOK_FOR_ANSWER_MS);
	void wake(Date.now() + ORDER_GOOD_FOR_MS, () => answered);
	try {
		return await promise;
	} finally {
		unsubscribe();
		clearInterval(looking);
		clearTimeout(givingUp);
	}
};

const levelWithRoom = async () => {
	const engine = getSyncEngine();
	if (engine) {
		await waitForCatchUp(engine, {
			drain: true,
			current: () => getSyncEngine() === engine,
		});
	}
};

// Has the server do what was pressed here, and does here what its screen would
// have done. `why`: it wasn't done.
export const askServerToCall = async (
	type: string,
	name: string,
	param: unknown,
	conditions: Conditions,
): Promise<{ value?: unknown; why?: string }> => {
	if (type === "playMenu" && name === "onePick") {
		// (This team's own ready-up, so done from here.)
		await capDraftReadyForOnePick(
			typeof param === "number" ? param : undefined,
		);
	}
	const call: CommissionerCall = {
		type,
		name,
		param,
		tid: g.get("userTid"),
		sid: g.get("userSid"),
		crossing: consumeCrossingNextSimStop(),
	};
	const packed = await compressSerialized(serializeChangeset(call as any));
	if (packed.length > LONGEST_ASK) {
		return { why: "That's more than the league's server can take at once." };
	}
	return askAndFollow(
		"call",
		packed,
		conditions,
		isPlayoffDayAdvanceCall(type, name) ? 1 : 0,
	);
};

// A move of this device's own GM (server/orders.ts), the same way.
export const askServerToMove = (
	name: string,
	param: unknown,
	conditions: Conditions,
) => askAndFollow(name, param, conditions);

const askAndFollow = async (
	name: string,
	param: unknown,
	conditions: Conditions,
	sims = 0,
): Promise<{ value?: unknown; why?: string }> => {
	const answer = await lock.whileWorkerBusy(async () => {
		simsAsked += sims;
		await showDoing();
		try {
			const answer = await ask(name, param);
			if (answer.ok) {
				await levelWithRoom();
			}
			return answer;
		} finally {
			simsAsked = Math.max(0, simsAsked - sims);
			await showDoing();
		}
	});
	syncDebugLog("server:answered", { name, ok: answer.ok });
	if (!answer.ok) {
		return { why: answer.why };
	}
	for (const said of answer.said ?? []) {
		await say(said, conditions);
	}
	// (A new phase's page has come up with the phase, where this device goes to
	// them at all.)
	if (answer.goTo !== undefined && !isPhaseLanding(answer.goTo)) {
		void toUI("realtimeUpdate", [[], atHome(answer.goTo)], conditions);
	}
	return {
		value:
			answer.value === undefined
				? undefined
				: deserializeChangeset(await decompressSerialized(answer.value)),
	};
};

// The league's end, from its commissioner: everything of it in the room goes,
// which only its server may see to.
export const endLeagueOnServer = async (code: string) => {
	// (The room going is no news to this device.)
	expected = false;
	const response = await fetch(`${leagueServer()!.url}/end/${code}`, {
		method: "POST",
		body: JSON.stringify({ key: commissionerKey }),
	}).catch(() => undefined);
	if (!response?.ok) {
		expected = true;
		throw new Error(
			"The league's server isn't answering. Try again in a few minutes.",
		);
	}
};

// Auto play as a commissioner sets it. Undefined: done.
export const askServerForAutoPlay = async (
	autoPlay: CommissionerAutoPlay,
): Promise<string | undefined> => {
	const answer = await ask("autoPlay", autoPlay);
	return answer.ok ? undefined : answer.why;
};
