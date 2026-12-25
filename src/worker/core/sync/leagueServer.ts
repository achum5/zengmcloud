// A LEAGUE WITH A SERVER OF ITS OWN, from a device's side
// (common/leagueServer.ts says what that is, server/ is the server).
//
// Nothing here writes such a league. What is pressed goes to the server, with
// this device's key, by which it knows whose it is (partHere.ts). A
// commissioner's or a mod's shows what the device in charge of simming would,
// and what comes of it all comes back as it does to everybody
// (callInServerLeague.ts).

import { hashSavedTrade } from "../../../common/hashSavedTrade.ts";
import {
	SERVER_LID,
	type CommissionerAutoPlay,
	type LeagueServer,
	type OrderAnswer,
	type OwnAttributes,
	type Said,
	type ServerCall,
} from "../../../common/leagueServer.ts";
import type { PeopleAsk } from "../../../common/leaguePeople.ts";
import { saveName } from "../../../common/onlineLeague.ts";
import { escapeXml } from "../../../common/uniform.ts";
import type { Conditions, TradeTeams } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import {
	g,
	local,
	lock,
	logEvent,
	toUI,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { league, trade } from "../index.ts";
import { refreshRealTeamInfo } from "../league/realTeamInfoFile.ts";
import {
	isPlayoffDayAdvanceCall,
	isSimAuthorityLockedCall,
} from "./actionLabels.ts";
import { waitForCatchUp } from "./catchUpWait.ts";
import { isPhaseLanding } from "./changeset.ts";
import { syncDebugLog } from "./debugLog.ts";
import { getSyncEngine } from "./engineHolder.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";
import { isCoCommissionerHere, isModHere } from "./partHere.ts";
import { OWN_ATTRIBUTES, settingsOf } from "./serverCalls.ts";
import { NotSent, sendToServer, wakeServer } from "./serverOrders.ts";
import { consumeCrossingNextSimStop } from "./tradeDeadlineGate.ts";
import type { SyncTransport } from "./types.ts";

// (A document in the room holds 1 MiB.)
const LONGEST_ASK = 900_000;
// What stopped a sim is still worth saying this long after, and a rewind.
const STOPPED_IS_NEWS_MS = 24 * 60 * 60_000;
const REWOUND_IS_NEWS_MS = 30 * STOPPED_IS_NEWS_MS;

// What the server knows this device by. (`commissioner`: from before there
// were roles, what makes it the commissioner's.)
export type ServerKeys = { device?: string; commissioner?: string };

let transport: SyncTransport | undefined;
let keys: ServerKeys = {};
let simsAsked = 0;
// It's known to have one, from before the room has said so.
let expected = false;
// Till when it's shut, as it last said. (Its room can be shut as well by then,
// and say nothing more.)
let restingTill: number | undefined;

export const setupLeagueServer = (
	next: SyncTransport,
	itsKeys: ServerKeys,
	expect = false,
) => {
	transport = next;
	keys = itsKeys;
	expected = expect;
};

export const setServerKeys = (itsKeys: ServerKeys) => {
	keys = itsKeys;
};

const untilThen = (at: number) =>
	new Date(at).toLocaleString([], {
		...(at - Date.now() > 20 * 60 * 60_000
			? { month: "short", day: "numeric" }
			: {}),
		hour: "numeric",
		minute: "2-digit",
	});
// What to say while it's shut.
export const whyResting = () =>
	restingTill !== undefined && restingTill > Date.now()
		? `The league's server reached its spending limit. It's back at ${untilThen(restingTill)}, with nothing lost.`
		: undefined;

export const serverKeys = () => keys;

export const leagueServer = (): LeagueServer | undefined =>
	getSyncEngine()?.getAuthority()?.server;

// Nobody sims this league but its server, whether or not that is up yet.
export const simmedByServer = () => expected || leagueServer() !== undefined;

// (A co-commissioner is one too.)
export const isCommissioner = () =>
	isCoCommissionerHere() && leagueServer() !== undefined;
export const maySim = () => isModHere() && leagueServer() !== undefined;

// Shown, and may press, what goes with being in charge of simming.
export const inChargeHere = () =>
	getSyncEngine()?.isAuthority() === true || maySim();

// The sim the server is part way through (or about to start on) is shown to
// whoever may have it sim as one running here would be: the status, Stop in
// the menu, the logo.
const showDoing = async () => {
	const doing = maySim()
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
	keys = {};
	simsAsked = 0;
	expected = false;
	restingTill = undefined;
	local.serverResting = undefined;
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

// News of the server's, said once on each device it's for - and not on one
// that has only had the league since.
const sayOnce = async (
	key: "syncServerStopped" | "syncServerRewound",
	{ at, ...said }: Said & { at: number },
	isNewsForMs: number,
) => {
	if (at < Date.now() - isNewsForMs) {
		return;
	}
	const row = await idb.meta.get("leagues", g.get("lid")!);
	const since = Math.max(row?.[key] ?? 0, row?.created?.getTime() ?? 0);
	if (!row || since >= at) {
		return;
	}
	row[key] = at;
	await idb.meta.put("leagues", row);
	await say({ ...said, persistent: true });
};

const listeners = new Set<() => void>();
export const onLeagueServerChange = (changed: () => void) => {
	listeners.add(changed);
	return () => {
		listeners.delete(changed);
	};
};

// (Told of every change of who is in charge of simming.)
export const leagueServerChanged = async () => {
	for (const changed of listeners) {
		changed();
	}
	if (leagueServer() && !expected) {
		expected = true;
		const row = await idb.meta.get("leagues", g.get("lid")!);
		if (row) {
			row.syncServer = true;
			await idb.meta.put("leagues", row);
		}
	}
	const server = leagueServer();
	if (server && server.resting !== restingTill) {
		restingTill = server.resting;
		local.serverResting =
			whyResting() && `Server back at ${untilThen(restingTill!)}`;
		await updateStatus();
	}
	await showDoing();
	const { stopped, rewound } = server ?? {};
	// (A sim nobody was looking at ended early.)
	if (stopped && maySim()) {
		await sayOnce("syncServerStopped", stopped, STOPPED_IS_NEWS_MS);
	}
	if (rewound) {
		await sayOnce(
			"syncServerRewound",
			{
				at: rewound.at,
				type: "info",
				text: `${escapeXml(rewound.by)} rewound the league to ${saveName(rewound.to)}.`,
			},
			REWOUND_IS_NEWS_MS,
		);
	}
	const resting = whyResting();
	if (resting !== undefined && isCommissioner()) {
		await sayOnce(
			"syncServerStopped",
			{ type: "error", text: resting, at: restingTill! },
			STOPPED_IS_NEWS_MS,
		);
	}
};

const toWake = (its: SyncTransport) => ({
	wake: async (url: string) => (await its.wakeServer?.(url)) ?? false,
	url: () => leagueServer()?.url,
});

// Something it may have been waiting for - a change queued from before the
// league had a server - is in the room.
let waking = false;
export const wakeIfWaiting = () => {
	if (transport && leagueServer()?.waiting && !waking) {
		waking = true;
		void wakeServer(toWake(transport), Date.now() + 30_000).finally(() => {
			waking = false;
		});
	}
};

// (Two moves made one right after the other get there in that order.)
let sending: Promise<unknown> = Promise.resolve();

const ask = async (
	name: string,
	param: () => unknown,
): Promise<OrderAnswer> => {
	const resting = whyResting();
	if (resting !== undefined) {
		return { ok: false, lost: true, why: resting };
	}
	const asked = transport;
	if (!asked?.sendOrder) {
		return {
			ok: false,
			lost: true,
			why: "Not connected to the league's server.",
		};
	}
	const whose = { key: keys.device, uid: asked.clientId };
	const tid = g.get("userTid");
	return sendToServer({
		send: async (id) => {
			const sent = sending.then(async () =>
				asked.sendOrder!(id, { tid, name, param: await param(), ...whose }),
			);
			sending = sent.catch(() => {});
			return sent;
		},
		subscribeOrderAnswer: (sent, onAnswer) =>
			asked.subscribeOrderAnswer!(sent, onAnswer),
		fetchOrderAnswer: (sent) => asked.fetchOrderAnswer!(sent),
		...toWake(asked),
	});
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

const pack = (value: unknown) =>
	compressSerialized(serializeChangeset(value as any));
const unpack = async (packed: string) =>
	deserializeChangeset(await decompressSerialized(packed)) as unknown;

// The school this device's GM coaches or follows, as the server keeps it.
const ownHere = (): OwnAttributes =>
	Object.fromEntries(OWN_ATTRIBUTES.map((key) => [key, g.get(key)]));
export const keepOwn = async (own: OwnAttributes) => {
	if (JSON.stringify(own) !== JSON.stringify(ownHere())) {
		await league.setGameAttributes(own as any);
		await updateStatus();
		await updatePlayMenu();
		await toUI("realtimeUpdate", [["gameAttributes"]]);
	}
};

const callOf = async (
	type: string,
	name: string,
	param: unknown,
	proposed: TradeTeams | undefined,
): Promise<ServerCall> => {
	const settings = settingsOf(type, name);
	if (settings.length > 0) {
		await refreshRealTeamInfo({ now: true });
	}
	return {
		type,
		name,
		param,
		tid: g.get("userTid"),
		own: ownHere(),
		...(isSimAuthorityLockedCall(type, name) && consumeCrossingNextSimStop()
			? { crossing: true }
			: {}),
		...(proposed ? { trade: proposed } : {}),
		...(settings.length > 0
			? {
					settings: Object.fromEntries(
						await Promise.all(
							settings.map(async (key) => [key, await getMetaAttribute(key)]),
						),
					),
				}
			: {}),
	};
};

// Has the server do what was pressed here, and does here what its screen would
// have done. `why`: it wasn't done (`threw`: it went wrong, saying this).
export const askServerToCall = async (
	type: string,
	name: string,
	param: unknown,
	conditions: Conditions,
): Promise<{ value?: unknown; why?: string; threw?: true }> => {
	const proposed =
		type === "main" && name === "proposeTrade"
			? (await trade.get()).teams
			: undefined;
	const call = await callOf(type, name, param, proposed);
	const sims = isPlayoffDayAdvanceCall(type, name) ? 1 : 0;
	const answer = await lock.whileWorkerBusy(async () => {
		simsAsked += sims;
		await showDoing();
		try {
			const answer = await ask("call", async () => {
				const packed = await pack(call);
				if (packed.length > LONGEST_ASK) {
					throw new NotSent(
						"That's more than the league's server can take at once.",
					);
				}
				return packed;
			});
			if (answer.ok) {
				await levelWithRoom();
			}
			return answer;
		} finally {
			simsAsked = Math.max(0, simsAsked - sims);
			await showDoing();
		}
	});
	syncDebugLog("server:answered", { type, name, ok: answer.ok });
	if (!answer.ok) {
		return { why: answer.why, threw: answer.threw };
	}
	if (answer.own !== undefined) {
		await keepOwn((await unpack(answer.own)) as OwnAttributes);
	}
	const value =
		answer.value === undefined ? undefined : await unpack(answer.value);
	if (proposed) {
		// (Made, or with the other GM now.)
		const { accepted, offered } = value as {
			accepted: boolean;
			offered?: boolean;
		};
		if (accepted || offered) {
			await idb.cache.savedTrades.delete(hashSavedTrade(proposed));
			await trade.clear();
			await toUI("realtimeUpdate", [[]]);
		}
	}
	for (const said of answer.said ?? []) {
		await say(said, conditions);
	}
	// (A new phase's page has come up with the phase, where this device goes to
	// them at all.)
	if (answer.goTo !== undefined && !isPhaseLanding(answer.goTo)) {
		void toUI("realtimeUpdate", [[], atHome(answer.goTo)], conditions);
	}
	return { value };
};

const askAndFollow = async (...order: Parameters<typeof ask>) => {
	const answer = await ask(...order);
	if (!answer.ok) {
		throw new Error(answer.why);
	}
	await levelWithRoom();
	return answer.value === undefined ? undefined : unpack(answer.value);
};

// Who is who, as somebody who may changes it, and passwords for it
// (server/people.ts says what each takes).
export const askServerOfPeople = (name: PeopleAsk, param?: unknown) =>
	askAndFollow(name, () => param);

// Says who this device's person is, and what they go by. False: nobody the
// server knows.
export const sayHello = async (name: string) => {
	const { commissioner } = keys;
	const answer = await ask("hello", () => ({ name, commissioner }));
	if (!answer.ok && answer.lost) {
		throw new Error(answer.why);
	}
	return answer.ok;
};

// The league back to one of its saves.
export const askServerToRewind = (to: string) =>
	askAndFollow("rewind", () => ({ to }));

// The Discord its news goes to, by a link to it (or, null, no more).
export const askServerForDiscord = (link: string | null) =>
	askAndFollow("discord", () => link);

// The league's end, from its commissioner: everything of it in the room goes,
// which only its server may see to.
export const endLeagueOnServer = async (code: string) => {
	// (The room going is no news to this device.)
	expected = false;
	const response = await fetch(`${leagueServer()!.url}/end/${code}`, {
		method: "POST",
		body: JSON.stringify({ key: keys.device }),
	}).catch(() => undefined);
	if (!response?.ok) {
		expected = true;
		throw new Error(
			"The league's server isn't answering. Try again in a few minutes.",
		);
	}
};

// What the league waits for its GMs to do (the step with this key), given its
// time once more.
export const askServerForMoreTime = (key: string | undefined) =>
	askAndFollow("moreTime", () => key);

// Auto play as a commissioner sets it. Undefined: done.
export const askServerForAutoPlay = async (
	autoPlay: CommissionerAutoPlay,
): Promise<string | undefined> => {
	const answer = await ask("autoPlay", () => autoPlay);
	return answer.ok ? undefined : answer.why;
};
