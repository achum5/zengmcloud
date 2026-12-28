// WHAT A DEVICE ASKS FOR, done here by the game's own calls: a GM's for their
// team, if it's one of theirs to make (moves.ts); a commissioner's for
// whichever team they are looking at.

import { promisify } from "node:util";
import { gunzip } from "node:zlib";
import {
	ORDER_GOOD_FOR_MS,
	type OrderAnswer,
	type OwnAttributes,
	type Said,
	type ServerCall,
} from "../src/common/leagueServer.ts";
import {
	gmOf,
	isAtLeast,
	isGm,
	type Level,
} from "../src/common/leaguePeople.ts";
import type { Conditions } from "../src/common/types.ts";
import api from "../src/worker/api/index.ts";
import { isPlayoffDayAdvanceCall } from "../src/worker/core/sync/actionLabels.ts";
import { draftBoardEntry } from "../src/worker/core/sync/draftBoard.ts";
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
import { isOwnGameSimCall } from "../src/worker/core/sync/ownGameSimGate.ts";
import { settingsOf, whoAsksFor } from "../src/worker/core/sync/serverCalls.ts";
import {
	allowCrossingNextSimStop,
	clearCrossingNextSimStop,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import { trade } from "../src/worker/core/index.ts";
import type {
	DraftReadyEntry,
	DraftBoardEntry,
	FaBoardEntry,
} from "../src/worker/core/sync/types.ts";
import { idb } from "../src/worker/db/index.ts";
import { putMetaAttribute } from "../src/worker/db/metaAttributes.ts";
import { g } from "../src/worker/util/index.ts";
import type { Room } from "./host.ts";
import { asUser } from "./league.ts";
import { allNumbers, CHECKS, checkTrade, need, Refused } from "./moves.ts";
import { isHere } from "./steps.ts";
import {
	isOfPeople,
	personOf,
	playPeople,
	type Desk,
	type People,
	type Person,
} from "./people.ts";

export type Order = {
	id: string;
	tid: number;
	name: string;
	param: any;
	// Whose device sent it: its own key, and its uid, which the room has
	// checked.
	key?: string;
	uid?: string;
	// When the room took it in (the cloud's clock).
	at: number;
};

// An order as the server takes it, with the call it asks for.
export type Heard = Order & { call?: ServerCall };

export type Asked = { said: Said[]; goTo?: string };

// A team has one board. (A device's of before was kept by the device.)
const putTheirs = <T extends { tid: number }>(
	changed: Record<string, T | null>,
	there: Record<string, T | null>,
	entry: T | null,
) => {
	const tid = g.get("userTid");
	for (const [key, other] of Object.entries({ ...there, ...changed })) {
		if (other?.tid === tid) {
			changed[key] = null;
		}
	}
	changed[`team${tid}`] = entry;
};

// What the teams have put up beside the league itself: their ready-ups, and
// the free agents and the prospects they are after. What a move changes of them (by where the
// room keeps it) goes in with the rest it changed.
export class Boards {
	readonly ready: Record<string, DraftReadyEntry | null> = {};
	readonly wanted: Record<string, FaBoardEntry | null> = {};
	readonly picks: Record<string, DraftBoardEntry | null> = {};
	private room: Pick<Room, "readyUps" | "faBoards" | "draftBoards">;

	constructor(room: Boards["room"]) {
		this.room = room;
	}

	async readyUps() {
		return { ...(await this.room.readyUps()), ...this.ready };
	}

	async setReady(entry: DraftReadyEntry | null, tid = g.get("userTid")) {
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
		for (const key of Object.keys(await this.room.draftBoards())) {
			this.picks[key] = null;
		}
	}

	async setWanted(entry: FaBoardEntry | null) {
		putTheirs(this.wanted, await this.room.faBoards(), entry);
	}

	async setPicks(entry: DraftBoardEntry | null) {
		putTheirs(this.picks, await this.room.draftBoards(), entry);
	}
}

// What the orders of one turn leave behind besides the league: who is who, and
// the boards.
export type Turn = Desk & { boards: Boards };

// `broke`: it went wrong partway, and what it was played on is no good any
// more.
export type Outcome = { answer: OrderAnswer; broke?: true };

// (Room for it beside the league's changes in one save. A move's is one of up
// to 50.)
const LONGEST_VALUE = 400_000;
const LONGEST_OF_MOVE = 100_000;
const ONLY: Record<Level, string> = {
	commissioner: "Only the commissioner can do that.",
	coCommissioner: "Only a commissioner can do that.",
	mod: "Only a commissioner or mod can do that.",
};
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

const levelOf = (people: People, order: Order) =>
	personOf(people, order)?.level;

export const hear = async (order: Order, people: People): Promise<Heard> => {
	const heard: Heard = { ...order };
	if (order.name === "call") {
		const call = (await unpack(
			order.param,
			isAtLeast(levelOf(people, order), "coCommissioner")
				? LONGEST_CALL
				: LONGEST_MOVE,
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
const ASKS_SERVER: Record<string, Level> = {
	autoPlay: "mod",
	moreTime: "mod",
	rewind: "coCommissioner",
	discord: "coCommissioner",
};

// The level it takes to ask for. (Undefined: it's no business of the levels'.)
const levelFor = ({ name, call }: Heard): Level | undefined => {
	if (Object.hasOwn(ASKS_SERVER, name)) {
		return ASKS_SERVER[name];
	}
	const who =
		call &&
		(isStop(call) ? "mod" : whoAsksFor(call.type, call.name, call.param));
	return who === "mod"
		? "mod"
		: who === "commissioner"
			? "coCommissioner"
			: undefined;
};

// (One game: a GM's own, or any of them for whoever keeps the league moving.)
const isOneGame = (call: ServerCall) => isOwnGameSimCall(call.type, call.name);

// Whether it's played with the others that have come in, as a move of a team
// is - and whatever is only turned down. What it takes a level to ask for goes
// by itself: it can be a sim.
export const isMove = (heard: Heard, people: People) => {
	const least = levelFor(heard);
	return least === undefined || !isAtLeast(levelOf(people, heard), least);
};

// Why it isn't done, whatever is in it.
export const whyNot = (heard: Heard, people: People, simming: boolean) => {
	const { at, name, call } = heard;
	if (at < Date.now() - ORDER_GOOD_FOR_MS) {
		return "The league's server wasn't up in time.";
	}
	if (isOfPeople(name)) {
		return;
	}
	if (name === "takeTeam" || name === "freeTeam") {
		// (A page from before there were roles.)
		return "Reload this page to get the latest version of the game.";
	}
	const who = personOf(people, heard);
	const least = levelFor(heard);
	if (least === undefined) {
		if (!call || whoAsksFor(call.type, call.name) !== "gm") {
			return NOT_HERE;
		}
		const isTheirs = who !== undefined && isGm(who);
		if (
			!isTheirs &&
			!isAtLeast(who?.level, isOneGame(call) ? "mod" : "coCommissioner")
		) {
			return who?.team
				? "Only the team's GM can do that."
				: "You don't have a team in this league.";
		}
	} else if (!isAtLeast(who?.level, least)) {
		return ONLY[least];
	}
	// (And no sim goes on top of one part way through.)
	if (simming && call && isPlayoffDayAdvanceCall(call.type, call.name)) {
		return "A sim is already running.";
	}
};

// Who is who, as one of them asks.
const playAsPeople = async (
	name: Parameters<typeof playPeople>[0],
	heard: Heard,
	turn: Turn,
): Promise<OrderAnswer> => {
	const { people, value, why } = await playPeople(
		name,
		turn,
		heard,
		heard.param,
	);
	// (Whoever takes a team over hasn't said they're ready.)
	for (const { id, team } of people.list) {
		if (
			team &&
			!team.assistant &&
			gmOf(turn.people.list, team.tid)?.id !== id
		) {
			await turn.boards.setReady(null, team.tid);
		}
	}
	turn.people = people;
	return why === undefined
		? {
				ok: true,
				...(value === undefined ? {} : { value: await pack(value) }),
			}
		: { ok: false, why };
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
	"main.draftBoardSet": async (pids, name, boards) => {
		await boards.setPicks(
			draftBoardEntry(pids, { tid: g.get("userTid"), name }),
		);
		return { ok: true };
	},
	"main.faBoardSet": async (wants, name, boards) => {
		await boards.setWanted(boardEntry(wants, { tid: g.get("userTid"), name }));
		return { ok: true };
	},
};

// What a commissioner does as a GM too, and hears why it came to nothing.
const FOR_ALL = new Set(["main.draftUser"]);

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
			// (A college game isn't kept in memory with the pros'.)
			!(await idb.merged.games.get(param as number))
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
	heard: Heard,
	turn: Turn,
	asked: Asked,
): Promise<Outcome> => {
	const call = heard.call!;
	const label = `${call.type}.${call.name}`;
	const who = personOf(turn.people, heard)!;
	const commissioner = isAtLeast(who.level, "coCommissioner");
	const mod = isAtLeast(who.level, "mod");
	// (Somebody without a team is looking at one all the same.)
	const tid = commissioner || !isGm(who) ? call.tid : who.team!.tid;
	let started = false;
	try {
		need(Number.isInteger(tid) && g.get("teamInfoCache")[tid]);
		const { value, own } = await asUser(
			{ tid, own: commissioner ? call.own : ownOf(turn.people, who, call.own) },
			async () => {
				let { param } = call;
				const check = CHECKS[label];
				const isFree = commissioner || (mod && isOneGame(call));
				if (check && (!isFree || INSTEAD[label] || FOR_ALL.has(label))) {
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
						name: gmOf(turn.people.list, tid)?.name ?? "",
						crossing: mod && call.crossing === true,
					},
					asked,
					turn.boards,
				);
			},
		);
		if (own) {
			turn.people = {
				...turn.people,
				list: turn.people.list.map((person) =>
					person.id === who.id ? { ...person, own } : person,
				),
			};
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
	return { answer: await playAsPeople(heard.name as any, heard, turn) };
};

// Whoever asks for something is there, but for what their device says by
// itself, and that they're going away.
const SAYS_NOTHING = new Set(["hello", "away", "phone"]);
export const whoIsHere = (order: Order, people: People): People => {
	const who = SAYS_NOTHING.has(order.name)
		? undefined
		: personOf(people, order);
	return who ? isHere(people, who.id, order.at) : people;
};

// What a GM's device says of their school goes only till the server has heard
// it once, and never for a school another GM has.
const ownOf = (
	{ list }: People,
	who: Person,
	told: OwnAttributes = {},
): OwnAttributes => {
	if (who.own) {
		return who.own;
	}
	const { userSid, followSid } = told;
	const theirs =
		userSid === undefined ||
		((g.get("collegeUserSids") ?? []).includes(userSid) &&
			!list.some(({ own }) => own?.userSid === userSid));
	return theirs ? told : { followSid };
};
