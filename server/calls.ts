// WHAT A DEVICE ASKS FOR, done here by the game's own calls: a GM's for the
// team their key opens, if it's one of theirs to make (moves.ts); a
// commissioner's for whichever team they are looking at.

import { promisify } from "node:util";
import { gunzip } from "node:zlib";
import {
	ORDER_GOOD_FOR_MS,
	type OrderAnswer,
	type OwnAttributes,
	type Said,
	type ServerCall,
} from "../src/common/leagueServer.ts";
import type { Conditions } from "../src/common/types.ts";
import api from "../src/worker/api/index.ts";
import { isPlayoffDayAdvanceCall } from "../src/worker/core/sync/actionLabels.ts";
import { boardEntry } from "../src/worker/core/sync/faBoard.ts";
import {
	onePickCap,
	readyEntriesOf,
	readyEntry,
} from "../src/worker/core/sync/draftReady.ts";
import {
	compressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import { settingsOf, whoAsksFor } from "../src/worker/core/sync/serverCalls.ts";
import {
	allowCrossingNextSimStop,
	clearCrossingNextSimStop,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { trade } from "../src/worker/core/index.ts";
import type {
	DraftReadyEntry,
	FaBoardEntry,
} from "../src/worker/core/sync/types.ts";
import { idb } from "../src/worker/db/index.ts";
import { putMetaAttribute } from "../src/worker/db/metaAttributes.ts";
import { g } from "../src/worker/util/index.ts";
import type { Room } from "./host.ts";
import { hashOfKey } from "./key.ts";
import { asUser } from "./league.ts";
import { allNumbers, CHECKS, checkTrade, need, Refused } from "./moves.ts";
import { freeSeat, takeSeat, teamOf, type Seats } from "./seats.ts";

export type Order = {
	id: string;
	tid: number;
	name: string;
	param: any;
	key?: string;
	// Whose device sent it, where the room has checked that.
	uid?: string;
	// When the room took it in (the cloud's clock).
	at: number;
};

// An order as the server takes it: whose it is, and what it asks for.
export type Heard = Order & { commissioner: boolean; call?: ServerCall };

export type Asked = { said: Said[]; goTo?: string };

// What the teams have put up beside the league itself: their ready-ups, and
// the free agents they are after. What a move changes of them (by where the
// room keeps it) goes in with the rest it changed.
export class Boards {
	readonly ready: Record<string, DraftReadyEntry | null> = {};
	readonly wanted: Record<string, FaBoardEntry | null> = {};
	private room: Pick<Room, "readyUps" | "faBoards">;

	constructor(room: Boards["room"]) {
		this.room = room;
	}

	async readyUps() {
		return { ...(await this.room.readyUps()), ...this.ready };
	}

	async setReady(entry: DraftReadyEntry | null) {
		const tid = g.get("userTid");
		for (const key of readyEntriesOf(await this.readyUps(), tid)) {
			this.ready[key] = null;
		}
		this.ready[`team${tid}`] = entry;
	}

	// Nobody's any more.
	async clear() {
		for (const key of Object.keys(await this.room.readyUps())) {
			this.ready[key] = null;
		}
		for (const key of Object.keys(await this.room.faBoards())) {
			this.wanted[key] = null;
		}
	}

	async setWanted(entry: FaBoardEntry | null) {
		const tid = g.get("userTid");
		const there = { ...(await this.room.faBoards()), ...this.wanted };
		for (const [key, other] of Object.entries(there)) {
			if (other?.tid === tid) {
				this.wanted[key] = null;
			}
		}
		this.wanted[`team${tid}`] = entry;
	}
}

// What the orders of one turn leave behind besides the league: whose team is
// whose, and the boards.
export type Turn = { seats: Seats; boards: Boards };

// `broke`: it went wrong partway, and what it was played on is no good any
// more.
export type Outcome = { answer: OrderAnswer; broke?: true };

// (Room for it beside the league's changes in one save. A move's is one of up
// to 50.)
const LONGEST_VALUE = 400_000;
const LONGEST_OF_MOVE = 100_000;
const ONLY_COMMISSIONERS = "Only a commissioner can do that.";
const NOT_HERE = "The league's server doesn't do that.";

const pack = (value: unknown) =>
	compressSerialized(serializeChangeset(value as any));
// (A little text can be a great deal once unpacked: only so much of it, from
// somebody who isn't a commissioner.)
const LONGEST_CALL = 100_000_000;
const LONGEST_MOVE = 5_000_000;
const PACKED = /^GZ\d+:/;
const unpack = async (packed: unknown, longest: number) => {
	if (typeof packed !== "string") {
		return;
	}
	const start = PACKED.exec(packed)?.[0].length;
	const text =
		start === undefined
			? packed
			: await promisify(gunzip)(Buffer.from(packed.slice(start), "base64"), {
					maxOutputLength: longest,
				});
	return deserializeChangeset(text.toString("utf8")) as unknown;
};

export const hear = async (
	order: Order,
	isCommissioner: boolean,
): Promise<Heard> => {
	const heard: Heard = { ...order, commissioner: isCommissioner };
	if (order.name === "call") {
		const call = (await unpack(
			order.param,
			isCommissioner ? LONGEST_CALL : LONGEST_MOVE,
		).catch(() => undefined)) as ServerCall | undefined;
		if (
			typeof call?.type === "string" &&
			typeof call.name === "string" &&
			Object.hasOwn(api, call.type) &&
			Object.hasOwn((api as any)[call.type], call.name)
		) {
			heard.call = call;
		}
	}
	return heard;
};

export const isStop = ({ type, name }: ServerCall) =>
	type === "playMenu" && (name === "stop" || name === "stopAuto");

// What a commissioner asks of the server itself, and not of the game.
const ASKS_SERVER = new Set(["autoPlay", "rewind"]);

// Whether it's played with the others that have come in, as a move of a team
// is - and whatever is only turned down. What only a commissioner may ask for
// goes by itself: it can be a sim.
export const isMove = ({ name, call, commissioner }: Heard) =>
	!commissioner ||
	(!ASKS_SERVER.has(name) &&
		!(
			call &&
			(isStop(call) || whoAsksFor(call.type, call.name) === "commissioner")
		));

// Why it isn't done, whatever is in it.
export const whyNot = (
	{ at, name, call, commissioner, key }: Heard,
	seats: Seats,
	simming: boolean,
) => {
	if (at < Date.now() - ORDER_GOOD_FOR_MS) {
		return "The league's server wasn't up in time.";
	}
	if (name === "takeTeam" || name === "freeTeam") {
		return;
	}
	if (ASKS_SERVER.has(name)) {
		return commissioner ? undefined : ONLY_COMMISSIONERS;
	}
	const who =
		call && (isStop(call) ? "commissioner" : whoAsksFor(call.type, call.name));
	if (!call || who === "here" || who === "never") {
		return NOT_HERE;
	}
	if (!commissioner) {
		if (teamOf(seats, key) === undefined) {
			return "You don't have a team in this league.";
		}
		if (who !== "gm") {
			return ONLY_COMMISSIONERS;
		}
	}
	// (And no sim goes on top of one part way through.)
	if (simming && isPlayoffDayAdvanceCall(call.type, call.name)) {
		return "A sim is already running.";
	}
};

// Whose team is whose, as one of them asks.
const playSeat = async (
	{ name, param, key, uid, commissioner }: Heard,
	turn: Turn,
): Promise<OrderAnswer> => {
	const tid = param?.tid;
	if (name === "freeTeam") {
		if (!commissioner && tid !== teamOf(turn.seats, key)) {
			throw new Refused(ONLY_COMMISSIONERS);
		}
		need(Number.isInteger(tid) && g.get("teamInfoCache")[tid]);
		turn.seats = await freeSeat(turn.seats, tid);
		return { ok: true };
	}
	need(key !== undefined && /^[\da-f]{64}$/.test(key));
	const taken = await takeSeat(turn.seats, {
		tid,
		name: param?.name,
		key: hashOfKey(key!),
		uid,
	});
	if ("takenBy" in taken) {
		return { ok: false, why: `${taken.takenBy} has that team.` };
	}
	turn.seats = taken.seats;
	return { ok: true };
};

// The calls that are the room's business and not the league's.
const INSTEAD: Record<
	string,
	(param: any, name: string, boards: Boards) => Promise<unknown>
> = {
	"main.draftSetReady": async (param, name, boards) => {
		await boards.setReady(
			readyEntry(await boards.readyUps(), {
				tid: g.get("userTid"),
				name,
				...param,
			}),
		);
		return { ok: true };
	},
	"main.faBoardSet": async (pids, name, boards) => {
		await boards.setWanted(boardEntry(pids, { tid: g.get("userTid"), name }));
		return { ok: true };
	},
};

// The device's own Global Settings, for as long as the call takes.
const withSettings = async <T>(
	{ type, name, settings }: ServerCall,
	run: () => Promise<T>,
) => {
	const keys = settingsOf(type, name);
	for (const key of keys) {
		if (settings?.[key] !== undefined) {
			await putMetaAttribute(key, settings[key] as any);
		}
	}
	try {
		return await run();
	} finally {
		for (const key of keys) {
			await idb.meta.delete("attributes", key);
		}
	}
};

const run = async (
	call: ServerCall,
	param: unknown,
	{ tid, name, crossing }: { tid: number; name: string; crossing: boolean },
	asked: Asked,
	boards: Boards,
) => {
	const label = `${call.type}.${call.name}`;
	const instead = INSTEAD[label];
	if (instead) {
		return instead(param, name, boards);
	}
	if (label === "playMenu.onePick") {
		// (One pick is all that is wanted now: draftReady.ts.)
		const ready = await boards.readyUps();
		const untilStep = await onePickCap(ready, tid, param as any);
		if (untilStep !== undefined) {
			await boards.setReady(readyEntry(ready, { tid, name, untilStep }));
		}
	}
	try {
		if (crossing) {
			allowCrossingNextSimStop();
		}
		const value = await withSettings(call, () =>
			(api as any)[call.type][call.name](param, { asked } satisfies Conditions),
		);
		if (
			(label === "actions.simGame" || label === "actions.liveGame") &&
			!(await idb.cache.games.get(param as number))
		) {
			throw new Refused(
				asked.said.at(-1)?.text ?? "That game can't be played right now.",
			);
		}
		return value;
	} finally {
		clearCrossingNextSimStop();
		if (label === "main.proposeTrade") {
			await trade.clear();
		}
	}
};

// Does it, as whoever asked.
const playCall = async (
	{ call: asksFor, commissioner, key }: Heard,
	turn: Turn,
	asked: Asked,
): Promise<Outcome> => {
	const call = asksFor!;
	const label = `${call.type}.${call.name}`;
	const tid = commissioner ? call.tid : teamOf(turn.seats, key)!;
	const seat = turn.seats[tid];
	let started = false;
	try {
		const { value, own } = await asUser(
			{ tid, own: commissioner ? call.own : ownOf(turn.seats, tid, call.own) },
			async () => {
				let { param } = call;
				const check = CHECKS[label];
				if (check && (!commissioner || INSTEAD[label])) {
					need(label === "main.updateBudget" || allNumbers(param));
					param = await check(param);
				}
				if (label === "main.proposeTrade") {
					await trade.create(await checkTrade(call.trade));
				}
				started = true;
				return run(
					call,
					param,
					{
						tid,
						name: seat?.name ?? "",
						crossing: commissioner && call.crossing === true,
					},
					asked,
					turn.boards,
				);
			},
		);
		if (own && seat?.key !== undefined) {
			turn.seats = { ...turn.seats, [tid]: { ...seat, own } };
		}
		const packed = value === undefined ? undefined : await pack(value);
		return {
			answer: {
				ok: true,
				...(packed !== undefined &&
				packed.length < (commissioner ? LONGEST_VALUE : LONGEST_OF_MOVE)
					? { value: packed }
					: {}),
				...(asked.said.length > 0 ? { said: asked.said } : {}),
				...(asked.goTo === undefined ? {} : { goTo: asked.goTo }),
				...(own ? { own: await pack(own) } : {}),
			},
		};
	} catch (error) {
		const why = error instanceof Error ? error.message : String(error);
		if (error instanceof Refused) {
			return {
				answer: { ok: false, why },
				...(started ? { broke: true } : {}),
			};
		}
		console.error(`${label} failed`, error);
		return { answer: { ok: false, why, threw: true }, broke: true };
	}
};

export const playOrder = async (
	heard: Heard,
	turn: Turn,
	asked: Asked = { said: [] },
): Promise<Outcome> => {
	if (heard.call) {
		return playCall(heard, turn, asked);
	}
	try {
		return { answer: await playSeat(heard, turn) };
	} catch (error) {
		if (error instanceof Refused) {
			return { answer: { ok: false, why: error.message } };
		}
		throw error;
	}
};

// What a GM's device says of their school goes only till the server has heard
// it once, and never for a school another GM has.
const ownOf = (
	seats: Seats,
	tid: number,
	told: OwnAttributes = {},
): OwnAttributes => {
	const seat = seats[tid];
	if (seat?.own) {
		return seat.own;
	}
	const { userSid, followSid } = told;
	const theirs =
		userSid === undefined ||
		((g.get("collegeUserSids") ?? []).includes(userSid) &&
			!Object.values(seats).some(({ own }) => own?.userSid === userSid));
	return theirs ? told : { followSid };
};
