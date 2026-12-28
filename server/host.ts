// THE LEAGUE'S SERVER: asleep until something wakes it (a GM's move, a tip, the
// end of a day), then it brings its copy of the league up to date, does what is
// due in the order it was due, saves it, says when to wake it next, and sleeps
// again.
//
// Being woken twice, late, or in the middle of something is harmless:
// - what is due is worked out from the room itself each time;
// - a save goes in whole or not at all, with the answers to the moves in it,
//   and only on top of the version it was made from. If the room has moved on -
//   another copy of this server, a league mate's device - this copy is thrown
//   away and it all starts again from the room.

import { createHash } from "node:crypto";
import {
	REWIND_ACTION,
	SERVER_ID,
	type LeagueServer,
	type OrderAnswer,
	type PhonePush,
	type Said,
} from "../src/common/leagueServer.ts";
import type { SyncedAutoPlay } from "../src/common/types.ts";
import { isGm, type OnlinePeople } from "../src/common/leaguePeople.ts";
import type {
	OnlineAbout,
	OnlineGms,
	OnlineSaves,
} from "../src/common/onlineLeague.ts";
import type { DiscordRoom } from "../src/worker/core/sync/discord.ts";
import { leagueAbout } from "../src/worker/core/sync/roomKeeper.ts";
import type { SimDayClaimDoc } from "../src/worker/core/sync/simDayClaimPolicy.ts";
import {
	readyTeamTids,
	stepForServer,
} from "../src/worker/core/sync/draftReady.ts";
import type {
	DraftReadyEntry,
	DraftBoardEntry,
	FaBoardEntry,
} from "../src/worker/core/sync/types.ts";
import { readOwn } from "../src/worker/core/sync/leagueCopy.ts";
import {
	clearRosterBlockNotice,
	isRosterBlocked,
} from "../src/worker/core/sync/simBlockedNotify.ts";
import { seasonOver, stageText } from "../src/worker/core/sync/stageText.ts";
import { idb } from "../src/worker/db/index.ts";
import { g } from "../src/worker/util/index.ts";
import {
	heldUp,
	look,
	whyHeld,
	type Due,
	type Look,
	type RoomAutoPlay,
} from "./autoPlay.ts";
import {
	Boards,
	hear,
	isMove,
	isStop,
	playOrder,
	whoIsHere,
	whyNot,
	type Asked,
	type Heard,
	type Order,
	type Outcome,
	type Turn,
} from "./calls.ts";
import {
	endHeldDay,
	nextDayOf,
	setSchedule,
	withMoreTime,
	type LongSim,
} from "./commissioner.ts";
import {
	applyVersion,
	asMoveOf,
	askTheRoom,
	DEVICES_COPY,
	goBackTo,
	noteSaved,
	openCopy,
	openDevicesCopy,
	packCopy,
	packDevicesCopy,
	play,
	restStatus,
	setAutoPlay,
	tellNews,
	type DevicesCopy,
	type Played,
} from "./league.ts";
import { DAY_MS, isOldSave, MOST_REWOUND_A_DAY, withSave } from "./saves.ts";
import {
	setNobodyWaitsFor,
	withGameDeciding,
} from "../src/worker/core/sync/absentGms.ts";
import { setGmsToAlert } from "../src/worker/core/sync/gmAlerts.ts";
import { awayTids, decisionsFor, noteMissed, type Missed } from "./steps.ts";
import {
	LeagueDiscord,
	newsOfAway,
	newsOfStep,
	nextLate,
	sendToPhones,
	splitForDiscord,
	splitNews,
	stillNews,
	withLate,
	type Notice,
	type Phone,
	type StepTold,
} from "./news.ts";
import { pushKey } from "./push.ts";
import {
	firstPeople,
	hasItsTeams,
	isCommissioners,
	peopleBefore,
	readersOf,
	personOf,
	setTeams,
	shownPeople,
	teamsFor,
	withPhones,
	type People,
} from "./people.ts";

export type HostState = {
	// Goes up with every write of it: one made from an older one is refused.
	n: number;
	autoPlay?: RoomAutoPlay;
	// Who is who, and which devices the room lets read each team's boards.
	people?: People;
	readers?: Record<number, string[]>;
	// (From before there were people, only teams with a key each and one for the
	// commissioners, hashed; or not even that.)
	commissioner?: string;
	seats?: Parameters<typeof peopleBefore>[0];
	// A sim of many days, part way through, and why the last one ended early.
	sim?: LongSim;
	stopped?: LeagueServer["stopped"];
	// The last save there is of the league (saves.ts): which one, the version
	// it's the league as of, when the next is due, and the last season whose end
	// there is one of. And the last time it was taken back to one.
	saved?: { id: string; version: number; nextAt: number; season?: number };
	rewound?: LeagueServer["rewound"];
	// News that isn't to be told yet, what the GMs have been told of the step in
	// front of the league, and its Discord, as they see it (news.ts).
	late?: Notice[];
	stepTold?: StepTold;
	discord?: LeagueServer["discord"];
	// What the devices were last told of all this, hashed.
	told?: string;
	// The newest full copy of the league, and when it was made.
	copy: { version: number; path: string; before?: string; at?: number };
	// And the devices' (leagueCopy.ts), when it was the server that made it, and
	// what it was made as: another version of the game makes its own.
	door?: { version: number; at: number; made?: string };
	// What the league's link says it is up to.
	about?: string;
	// The wake-up already asked for.
	wakeAt?: number;
	// What a server just started had in front of it, and how many have: one
	// that keeps bringing servers down is found out by it.
	trying?: { what: string; times: number; at: number };
};

export type RoomNow = {
	version: number;
	host: HostState;
	// The moves with no answer yet, first sent first.
	orders: Order[];
	// Which of the day's games have been simmed, or claimed by a device that is
	// playing one.
	simDay?: SimDayClaimDoc;
};

export type Save = {
	// Made on top of this version.
	from: number;
	action: string;
	payloads: string[];
	answers: { id: string; answer: OrderAnswer }[];
	host: HostState;
	// For the devices, when it's news.
	tell?: Tell;
	people?: OnlinePeople;
	// The teams whose devices aren't the same as before, and what they are now.
	readers: Record<number, string[]>;
	// What a move changed of the teams' boards, by where the room keeps it.
	boards?: Pick<Boards, "ready" | "wanted" | "picks">;
	saves?: OnlineSaves;
	games: Played["games"];
	// The lottery that is in it, for everybody to watch it drawn.
	reveal?: Played["reveal"];
	// Only over what the room said of it when it was read.
	simDay?: SimDayClaimDoc;
};

export type Tell = {
	autoPlay?: SyncedAutoPlay;
	server: Omit<LeagueServer, "url">;
};

// The league isn't there any more, or not yet.
export class NoLeague extends Error {}

export interface Room {
	readonly code: string;
	// (NoLeague: no server runs it.)
	read(): Promise<RoomNow>;
	fetchVersion(
		version: number,
	): Promise<{ action: string; serialized: string } | undefined>;
	// False: the room has moved on since it was read, and nothing was saved.
	save(save: Save): Promise<boolean>;
	fetchCopy(path: string): Promise<Uint8Array>;
	saveCopy(version: number, packed: Uint8Array): Promise<string>;
	dropCopy(path: string): Promise<void>;
	// The copy the devices take the league from, if there is one.
	devicesCopy(): Promise<
		| { version: number; pieces: AsyncIterator<Uint8Array>; room: string }
		| undefined
	>;
	// A new one, in the last one's place. (False: somebody else's is newer.)
	putDevicesCopy(copy: DevicesCopy): Promise<boolean>;
	// The games shown live that are over by now: what was there to show.
	clearGames(now: number): Promise<void>;
	putAbout(about: OnlineAbout): Promise<void>;
	// The room's first host document, who is who, and the saves it starts with.
	// False: it has one.
	begin(
		host: HostState,
		people: OnlinePeople,
		saves: OnlineSaves,
	): Promise<boolean>;
	// What there is of the league's saves, and each one's file by its id.
	saves(): Promise<OnlineSaves>;
	putSave(id: string, packed: Uint8Array): Promise<void>;
	fetchSave(id: string): Promise<Uint8Array | undefined>;
	dropSave(id: string): Promise<void>;
	// Those of a league that has ended. (Taken over: they aren't its any more.)
	savesOfEnded(code: string): Promise<OnlineSaves | undefined>;
	takeOverSaves(code: string): Promise<void>;
	// The teams' ready-ups, for what the league does once all of them are.
	readyUps(): Promise<Record<string, DraftReadyEntry | null>>;
	// The free agents each team is after, for the next day of free agency.
	faBoards(): Promise<Record<string, FaBoardEntry | null>>;
	// The prospects each is after, for the picks made for them.
	draftBoards(): Promise<Record<string, DraftBoardEntry | null>>;
	gms(): Promise<OnlineGms>;
	// The devices in it that show this ID, and what they go by.
	devicesCalled(id: string): Promise<{ uid: string; name: unknown }[]>;
	// When each of these devices last had the game open.
	lastSeen(uids: string[]): Promise<Record<string, number>>;
	// Where these devices' notifications go, and the league's Discord. No device
	// can read either.
	phones(uids: string[]): Promise<Record<string, Phone>>;
	putPhone(uid: string, push: PhonePush | undefined): Promise<void>;
	discord(): Promise<DiscordRoom | undefined>;
	putDiscord(discord: DiscordRoom | undefined): Promise<void>;
	// What the league is called.
	name(): Promise<string>;
	// (`again`: the one asked for before has already come. `early`: it comes
	// this long before.)
	wakeAt(
		at: number,
		options?: { again?: boolean; early?: number },
	): Promise<void>;
}

// A new full copy once this many versions, or this much of them, are on top of
// the last one: opening the league goes through them all.
const COPY_EVERY_VERSIONS = 40;
const COPY_EVERY_BYTES = 6_000_000;
// The devices' is made anew less often: it takes longer, and is only for one
// that is new, or has been away.
const DOOR_EVERY_VERSIONS = 120;
// What the league has changed is only kept for days (syncRetention.ts). So once
// a day, whatever else goes on, the server sees to it that both copies have it
// all.
const DAILY_AT_MS = 10 * 60 * 60_000;
const nextDaily = (now: number) =>
	Math.floor((now + DAY_MS - DAILY_AT_MS) / DAY_MS) * DAY_MS + DAILY_AT_MS;
// Google puts a server nobody has called for this long to sleep, and one
// asleep takes seconds to be up: it's woken this much before its time.
const ASLEEP_AFTER_MS = 10 * 60_000;
const EARLY_MS = 8000;
// Closer than this, it stays up for what is next. (A wake-up can come a little
// early, and one that went back to sleep then would have none on its way.)
const SOON_MS = EARLY_MS + 5000;
const MOVES_AT_ONCE = 50;
const CANT_PLAY: OrderAnswer = {
	ok: false,
	why: "The game couldn't play that move.",
};
// A move that has brought down this many servers in a row is refused, and a
// sim is tried again only now and then (it may be the servers, not the sim: a
// league is never stopped for good by it).
const GIVE_UP_AFTER = 3;
const TRY_AGAIN_MS = 10 * 60_000;
// A save that couldn't be made is made later.
const SAVE_AGAIN_MS = 10 * 60_000;
// When what is due can't be simmed - a GM's roster is over - it's tried again.
const HELD_MS = 60_000;
// A game a GM's device is playing is in the room in a few seconds.
const BEING_PLAYED_MS = 3000;
// A long sim goes on in a wake-up of its own after this long (Google ends one
// at 30 minutes), and one asked for as it starts sees to it if this one goes
// down.
const AWAKE_FOR_MS = 15 * 60_000;
const SAFETY_MS = 60_000;
// With another league of the same owner's waiting, after this long.
const TURN_MS = 10_000;
// A long sim's news is told every so often, and not each day's by itself.
const NEWS_WAITS_MS = 2 * 60_000;

// (Of the games on the schedule now, whatever was said of them before.)
const NOTHING_SIMMED: SimDayClaimDoc = {
	holderId: SERVER_ID,
	stageKey: "",
	day: 0,
	gids: [],
	at: 0,
};

const isOld = (
	copy: { version: number; at?: number } | undefined,
	version: number,
	most: number,
) =>
	version > (copy?.version ?? -1) &&
	(version >= (copy?.version ?? -Infinity) + most ||
		Date.now() > (copy?.at ?? 0) + DAY_MS - 60 * 60_000);

const inOrder = (value: unknown) =>
	JSON.stringify(value, (_key, v) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v,
	);
const same = (a: unknown, b: unknown) => inOrder(a) === inOrder(b);

// Whose devices may read each team's boards, where the room has it otherwise.
// (Every team's, in a room from before this was kept.)
const newReaders = (host: HostState) => {
	const before = host.readers ?? {};
	const now = host.people ? readersOf(host.people) : {};
	host.readers = now;
	return Object.fromEntries(
		Object.keys({ ...before, ...now })
			.map(Number)
			.filter((tid) => !same(before[tid], now[tid]))
			.map((tid) => [tid, now[tid] ?? []]),
	);
};

const labelOf = ({ name, call }: Heard) =>
	call ? `${call.type}.${call.name}` : `server.${name}`;

// The school each GM coaches, or follows.
const schoolsOf = ({ list }: People) =>
	list.flatMap(({ team, own }) => {
		const sid = own?.userSid ?? own?.followSid;
		return team && sid !== undefined ? { tid: team.tid, sid } : [];
	});

export type WakeReport = {
	did: string[];
	version: number;
	nextAt?: number;
	// Why what is due hasn't been simmed.
	held?: string;
	openedInMs?: number;
	conflicts: number;
};

// What a turn of a wake-up works on: the room as it was read, and what the
// server will leave in it (`host`, saved with whatever is played).
type Now = {
	version: number;
	host: HostState;
	simDay?: SimDayClaimDoc;
	shown?: SyncedAutoPlay;
	// What is next waits for something a GM does.
	waiting?: boolean;
};

const toTell = ({ host, shown, waiting }: Now, ownerKey: string) => {
	const tell: Tell = {
		...(shown ? { autoPlay: shown } : {}),
		server: {
			pushKey: pushKey(ownerKey),
			...(host.discord ? { discord: host.discord } : {}),
			...(host.sim ? { simming: restStatus(host.sim.rest) } : {}),
			...(host.stopped ? { stopped: host.stopped } : {}),
			...(host.rewound ? { rewound: host.rewound } : {}),
			...(waiting ? { waiting } : {}),
		},
	};
	const told = createHash("sha256")
		.update(inOrder(tell)!)
		.digest("hex")
		.slice(0, 16);
	return { tell, told };
};

export class LeagueHost {
	// The version the copy in memory is at; undefined: there's none.
	private at: number | undefined;
	private unsavedVersions = 0;
	private unsavedBytes = 0;
	private settled = false;
	// Orders that can't be played, and what they're answered.
	private broken = new Map<string, OrderAnswer>();
	private packing = false;
	private noSaveTill = 0;
	private autoPlayOn = false;
	private stopWaiting: (() => void) | undefined;
	// Something has come in since the room was last read.
	private nudged = false;

	// To be told, once it's asleep again or has been at it for long.
	private news: Notice[] = [];
	private newsSince = 0;
	private discord: LeagueDiscord;

	// Whether another league waits for this server.
	othersWait = () => false;
	// Its owner's, and where the game is (settings.ts).
	ownerKey = "";
	site = "";
	// (Told each time it gets somewhere.)
	alive = () => {};
	// Whether it's to do no more: what is saved is all there is, and it goes on
	// from that once somebody wakes it again.
	mustStop = () => false;

	private room: Room;
	private log: (event: string, data: Record<string, unknown>) => void;
	private pause: (ms: number) => Promise<unknown>;

	constructor(
		room: Room,
		log: LeagueHost["log"] = () => {},
		pause: LeagueHost["pause"] = (ms) =>
			new Promise((resolve) => {
				setTimeout(resolve, ms);
			}),
	) {
		this.room = room;
		this.log = log;
		this.pause = pause;
		this.discord = new LeagueDiscord(
			(discord) => room.putDiscord(discord),
			(error) => {
				log("discord", { why: String(error) });
			},
		);
	}

	private async bringUpToDate(now: RoomNow) {
		if (
			this.at === undefined ||
			this.at > now.version ||
			this.at < now.host.copy.version
		) {
			this.at = await openCopy(await this.room.fetchCopy(now.host.copy.path));
			this.unsavedVersions = 0;
			this.unsavedBytes = 0;
		}
		while (this.at < now.version) {
			const version: number = this.at + 1;
			const delta = await this.room.fetchVersion(version);
			if (!delta) {
				await this.openDevicesCopy(version);
				continue;
			}
			await applyVersion(version, delta.action, delta.serialized);
			this.at = version;
			this.unsavedVersions += 1;
			this.unsavedBytes += delta.serialized.length;
		}
	}

	// The devices let go of the changes that are in their own copy of the league
	// (roomKeeper.ts). A server nobody has woken for that long goes on from it,
	// as a device away for that long does.
	private async openDevicesCopy(version: number) {
		const copy = await this.room.devicesCopy();
		if (!copy || copy.version < version) {
			throw new Error(`Version ${version} can't be read`);
		}
		this.throwAway();
		await openDevicesCopy({ ...copy, own: await readOwn(idb.league) });
		this.at = copy.version;
		this.unsavedVersions = COPY_EVERY_VERSIONS;
	}

	// A league a device has just put online, from the copy of it that device has
	// made: from here on it is the server's to run, for whoever has this key
	// (hashed). What is in the way, if anything is.
	async begin(
		commissioner: string,
		userTid: number,
		// The device itself.
		seat: { name: string; key: string; uid: string },
		// The room it was in before, when it has been online already: its saves
		// come along.
		before?: string,
	): Promise<"not here yet" | "somebody else's" | undefined> {
		const already = async () => {
			const { host } = await this.room.read();
			return host.commissioner === commissioner ||
				(host.people && isCommissioners(host.people, commissioner))
				? undefined
				: "somebody else's";
		};
		try {
			return await already();
		} catch (error) {
			if (!(error instanceof NoLeague)) {
				throw error;
			}
		}
		const copy = await this.room.devicesCopy();
		if (!copy) {
			return "not here yet";
		}
		this.throwAway();
		await openDevicesCopy({ ...copy, userTid });
		const { version } = copy;
		const at = Date.now();
		const path = await this.room.saveCopy(version, await packCopy(version));
		const { name, key, uid } = seat;
		const people = firstPeople(userTid, name, [
			{ key, uid },
			...(key === commissioner ? [] : [{ key: commissioner }]),
		]);
		const saves =
			before === undefined ? undefined : await this.room.savesOfEnded(before);
		const begun = await this.room.begin(
			{
				n: 0,
				people,
				copy: { version, path, at },
				door: { version, at, made: DEVICES_COPY },
			},
			shownPeople(people),
			saves ?? { saves: [], rewinds: [] },
		);
		if (!begun) {
			// (Asked twice, the second time while the first was at it.)
			this.throwAway();
			await this.room.dropCopy(path);
			return already();
		}
		if (saves) {
			await this.room.takeOverSaves(before!);
		}
		this.at = version;
		this.unsavedVersions = 0;
		this.unsavedBytes = 0;
	}

	// The copy the league's link gives, and what the link says of the league.
	private async renewDoor(
		{ door, about }: HostState,
		version: number,
	): Promise<Pick<HostState, "door" | "about">> {
		const after = { door, about };
		const upTo = `${g.get("season")} ${g.get("phase")}`;
		if (upTo !== about) {
			await this.room.putAbout(await leagueAbout());
			after.about = upTo;
		}
		if (
			door?.made !== DEVICES_COPY ||
			isOld(door, version, DOOR_EVERY_VERSIONS)
		) {
			const at = Date.now();
			await this.room.clearGames(at);
			await this.room.putDevicesCopy(await packDevicesCopy(version));
			after.door = { version, at, made: DEVICES_COPY };
			this.log("door", { version, ms: Date.now() - at });
		}
		return after;
	}

	// (A copy with changes the room hasn't got is never played on.)
	private throwAway() {
		this.at = undefined;
	}

	private async save(
		now: Now,
		{
			action = "server",
			payloads = [],
			games = [],
			reveal,
			answers = [],
			simDay,
			people,
			boards,
			saves,
		}: Partial<Omit<Save, "from" | "host" | "tell" | "readers">> = {},
	) {
		const { version: from, host } = now;
		const readers = newReaders(host);
		const { tell, told } = toTell(now, this.ownerKey);
		const news = told !== host.told;
		host.told = told;
		let saved = false;
		try {
			saved = await this.room.save({
				from,
				action,
				payloads,
				answers,
				host,
				games,
				reveal,
				simDay,
				people,
				readers,
				boards,
				saves,
				...(news ? { tell } : {}),
			});
		} catch (error) {
			// (It may be in the room all the same.)
			this.throwAway();
			throw error;
		}
		if (!saved) {
			this.throwAway();
			return false;
		}
		const version = from + payloads.length;
		if (payloads.length > 0) {
			await noteSaved(version);
			this.unsavedVersions += payloads.length;
			this.unsavedBytes += payloads.reduce((n, p) => n + p.length, 0);
		}
		this.at = version;
		return true;
	}

	// The first thing a new server does is write down what it is about to try.
	// How many have by now; undefined: the room has moved on.
	private async trying(now: Now, what: string) {
		if (this.settled) {
			return 0;
		}
		const { trying } = now.host;
		const times = trying?.what === what ? trying.times + 1 : 1;
		now.host.trying = { what, times, at: Date.now() };
		return (await this.save(now)) ? times : undefined;
	}

	// What was tried is played and saved.
	private async savePlayed(
		now: Now,
		action: string,
		{
			payloads,
			games,
			simDay,
			reveal,
			news = [],
		}: Pick<Played, "payloads" | "games" | "simDay" | "reveal"> &
			Partial<Pick<Played, "news">>,
		more: Pick<Partial<Save>, "answers" | "people" | "boards" | "saves"> = {},
	) {
		delete now.host.trying;
		const { late, due } = splitNews(news, Date.now());
		if (late.length > 0) {
			now.host.late = withLate(now.host.late, late);
		}
		if (
			!(await this.save(now, {
				action,
				payloads,
				games,
				simDay,
				reveal,
				...more,
			}))
		) {
			return false;
		}
		this.settled = true;
		this.isNews(due);
		return true;
	}

	// (Only once what it's of is saved.)
	private isNews(news: readonly Notice[]) {
		if (news.length > 0) {
			if (this.news.length === 0) {
				this.newsSince = Date.now();
			}
			this.news.push(...news);
		}
	}

	// Whether there's anybody to tell the league's news to.
	private hasEars({ people, discord }: HostState) {
		return (
			(discord !== undefined && !discord.lost) ||
			people?.list.some(({ devices }) => devices.some(({ phone }) => phone)) ===
				true
		);
	}

	// Told to the phones, and on its way to Discord. (What that finds out about
	// them goes in with the next save.)
	private async tellNews(host: HostState) {
		const all = this.news;
		this.news = [];
		if (all.length === 0 || !host.people) {
			return;
		}
		try {
			const news = await stillNews(all);
			const { later, gone, sent } = await sendToPhones(host.people, news, {
				phones: (uids) => this.room.phones(uids),
				ownerKey: this.ownerKey,
				site: this.site,
			});
			if (later.length > 0) {
				host.late = withLate(host.late, later);
			}
			if (gone.length > 0) {
				host.people = withPhones(host.people, undefined, gone, false);
				for (const uid of gone) {
					await this.room.putPhone(uid, undefined);
				}
			}
			this.log("news", { news: news.length, phones: sent, gone: gone.length });
			if (host.discord && !host.discord.lost) {
				const { posts, later } = await splitForDiscord(
					host.people,
					news,
					(uids) => this.room.phones(uids),
				);
				if (later.length > 0) {
					host.late = withLate(host.late, later);
				}
				await this.discord.post(posts, await this.room.discord());
			}
		} catch (error) {
			// (It's all in the game too.)
			this.log("no news", { why: (error as Error).message });
		}
	}

	// Once what goes to Discord is there. True: its link turned out to be no
	// good any more, which its people are to be told.
	async newsTold() {
		await this.discord.done();
		return this.discord.isLost;
	}

	// News whose time has come, and what the GMs are to know of the step in
	// front of the league. Undefined: neither. False: the room has moved on.
	private async lookForNews(
		now: Now,
		looked: Look | undefined,
	): Promise<{ saved?: boolean; next?: number }> {
		const { host } = now;
		if (this.discord.isLost && host.discord && !host.discord.lost) {
			host.discord = { ...host.discord, lost: true };
			this.discord.isLost = false;
			return { saved: await this.save(now) };
		}
		if (!this.hasEars(host)) {
			delete host.late;
			return {};
		}
		const { late, due } = splitNews(host.late ?? [], Date.now());
		const { told, news, next } = await newsOfStep(
			host.stepTold,
			looked ?? {},
			() => this.room.readyUps(),
		);
		if (due.length === 0 && same(told, host.stepTold ?? {})) {
			return { next };
		}
		host.late = withLate(late, []);
		host.stepTold = told;
		if (!(await this.save(now))) {
			return { saved: false };
		}
		this.isNews([...due, ...news]);
		return { saved: true };
	}

	// The league as it is, saved: which of its saves that is, and what there is of
	// them with it. (Nothing has changed since the last one: it's that one.)
	private async saveLeague(
		{ version, host }: Now,
		list: OnlineSaves,
		text: string,
		kept: boolean,
	) {
		let id = `${this.room.code}/${version}`;
		if (host.saved?.version === version) {
			({ id } = host.saved);
		} else {
			const started = performance.now();
			const packed = await packCopy(version);
			await this.room.putSave(id, packed);
			this.log("saved", {
				version,
				kb: Math.round(packed.length / 1000),
				ms: Math.round(performance.now() - started),
			});
		}
		return {
			id,
			list: withSave(list, {
				id,
				at: Date.now(),
				text,
				...(kept ? { kept } : {}),
			}),
		};
	}

	// The league saved, once a day and as each season ends. Undefined: neither
	// is now. False: the room has moved on.
	private async saveInTime(now: Now): Promise<boolean | undefined> {
		const { host, version } = now;
		const { saved } = host;
		const over = seasonOver();
		const seasonEnds = saved && over !== undefined && over !== saved.season;
		if (
			(saved && !seasonEnds && Date.now() + SOON_MS < saved.nextAt) ||
			Date.now() < this.noSaveTill
		) {
			return;
		}
		const later = {
			nextAt: nextDaily(Date.now() + SOON_MS),
			season: over ?? saved?.season,
		};
		if (saved && !seasonEnds && saved.version === version) {
			host.saved = { ...saved, ...later };
			return this.save(now);
		}
		const times = await this.trying(now, `save:${version}`);
		if (times === undefined) {
			return false;
		}
		if (times > GIVE_UP_AFTER) {
			// (It brings servers down: the league goes on without it.)
			host.saved = { id: "", version: -1, ...saved, ...later };
			return this.save(now);
		}
		let done;
		let old;
		try {
			const list = await this.room.saves();
			// (The first one is of the league as it came.)
			done = await this.saveLeague(
				now,
				list,
				seasonEnds ? `end of the ${over} season` : await stageText(),
				seasonEnds || !saved,
			);
			old = done.list.saves.filter(
				(save) => isOldSave(save) && save.id !== done!.id,
			);
		} catch (error) {
			this.noSaveTill = Date.now() + SAVE_AGAIN_MS;
			this.log("not saved", { version, why: (error as Error).message });
			return;
		}
		host.saved = { id: done.id, version, ...later };
		delete host.trying;
		const saves = {
			...done.list,
			saves: done.list.saves.filter((save) => !old.includes(save)),
		};
		if (!(await this.save(now, { saves }))) {
			return false;
		}
		this.settled = true;
		for (const { id } of old) {
			await this.room.dropSave(id);
		}
		return true;
	}

	// The league taken back to one of its saves, by a commissioner: the moment
	// before is saved first. (So this is undone the same way.)
	private async rewind(
		now: Now,
		order: Heard,
		answer: (
			answer: OrderAnswer,
			action?: string,
			played?: Pick<Played, "payloads" | "games" | "simDay">,
			more?: Pick<Save, "people" | "boards" | "saves">,
		) => Promise<boolean>,
	) {
		const { host } = now;
		const { id, param } = order;
		const refuse = (why: string) => answer({ ok: false, why });
		const list = await this.room.saves();
		const to = list.saves.find((save) => save.id === param?.to);
		if (!to) {
			return refuse("There's no such save.");
		}
		const isSaved = host.saved?.version === now.version;
		if (isSaved && host.saved!.id === to.id) {
			return refuse("The league is already there.");
		}
		const madeToday = new Set(
			list.rewinds
				.filter(({ at }) => at > Date.now() - DAY_MS)
				.map(({ undo }) => undo),
		);
		if (!isSaved && madeToday.size >= MOST_REWOUND_A_DAY) {
			return refuse("The league has been rewound too many times today.");
		}
		const { name, team } = personOf(host.people!, order)!;
		const by = team
			? `${name} (${g.get("teamInfoCache")[team.tid]!.abbrev})`
			: name;

		const packed = await this.room.fetchSave(to.id);
		if (!packed) {
			return refuse("That save can't be read.");
		}
		let before;
		try {
			before = await this.saveLeague(now, list, await stageText(), true);
		} catch (error) {
			this.log("not saved", { why: (error as Error).message });
			return refuse("The league couldn't be saved first. Try again.");
		}
		const started = performance.now();
		let went;
		try {
			went = await goBackTo(packed);
		} catch (error) {
			console.error("The rewind failed", error);
			this.broken.set(id, CANT_PLAY);
			// (Again from the room, without it.)
			this.throwAway();
			return true;
		}

		const version = now.version + went.payloads.length;
		const rewound = {
			at: Date.now(),
			by,
			to: { at: to.at, text: to.text },
		};
		host.rewound = rewound;
		host.saved = {
			id: to.id,
			version,
			nextAt: host.saved?.nextAt ?? nextDaily(Date.now() + SOON_MS),
			season: seasonOver(),
		};
		delete host.sim;
		delete host.stopped;
		delete host.late;
		delete host.stepTold;
		if (host.autoPlay) {
			// (The real clock's day is over: the league goes on with its next. And
			// whatever it waits for, it does from now on.)
			const { step: _, turn, ...autoPlay } = host.autoPlay;
			host.autoPlay = {
				...autoPlay,
				...(turn ? { turn: { ...turn, done: true } } : {}),
			};
		}
		const turn = this.turnOf(host);
		turn.people = await teamsFor(whoIsHere(order, turn.people));
		await turn.boards.clear();
		const done = await answer(
			{ ok: true, version },
			REWIND_ACTION,
			{ payloads: went.payloads, games: [], simDay: NOTHING_SIMMED },
			{
				...this.keep(host, turn),
				saves: {
					...before.list,
					rewinds: [...list.rewinds, { ...rewound, undo: before.id }],
				},
			},
		);
		if (done) {
			await this.room.clearGames(Infinity);
			this.log("rewound", {
				records: went.records,
				versions: went.payloads.length,
				kb: Math.round(went.payloads.reduce((n, p) => n + p.length, 0) / 1000),
				ms: Math.round(performance.now() - started),
			});
		}
		return done;
	}

	// Whether a GM's device is playing one of the day's games: nothing of what
	// was tried is kept then, and it's tried again once that game is in.
	private async waitsForTheirs({ beingPlayed, records }: Played) {
		if (!beingPlayed) {
			return false;
		}
		if (records > 0) {
			this.throwAway();
		}
		this.settled = true;
		await this.waitTill(Date.now() + BEING_PLAYED_MS);
		return true;
	}

	// Something new has come in: it's looked at now, not when the time waited
	// for has come.
	nudge() {
		this.nudged = true;
		this.stopWaiting?.();
	}

	private async waitTill(time: number) {
		if (this.nudged) {
			return;
		}
		const nudged = new Promise<void>((resolve) => {
			this.stopWaiting = resolve;
		});
		await Promise.race([this.pause(time - Date.now()), nudged]);
		this.stopWaiting = undefined;
	}

	// `alarms`: the wake-ups this one is, by when each was asked for.
	async wake(alarms: readonly number[] = []): Promise<WakeReport> {
		const report: WakeReport = { did: [], version: 0, conflicts: 0 };
		const awakeTill = Date.now() + AWAKE_FOR_MS;
		const turnTill = Date.now() + TURN_MS;
		askTheRoom(this.room, () => this.autoPlayOn);
		// What is due but can't be simmed as the league stands at this version.
		let held: { version: number; why: string; till: number } | undefined;
		let safe = false;
		// (Every turn but the last plays something, or finds the room moved on.)
		for (let idle = 0; idle < 500; idle++) {
			this.alive();
			if (this.mustStop()) {
				return report;
			}
			this.nudged = false;
			const room = await this.room.read();
			const started = performance.now();
			const cold = this.at === undefined;
			await this.bringUpToDate(room);
			if (cold) {
				report.openedInMs = Math.round(performance.now() - started);
			}
			if (room.version > report.version) {
				idle = 0;
			}
			report.version = room.version;
			const host = { ...room.host };

			this.autoPlayOn = host.autoPlay?.enabled === true;
			this.waitForGms(host);
			tellNews(
				this.hasEars(host)
					? {
							discord: host.discord !== undefined && !host.discord.lost,
							memberSchools: async () => schoolsOf(host.people!),
						}
					: undefined,
			);
			if (Date.now() > this.newsSince + NEWS_WAITS_MS) {
				await this.tellNews(host);
			}
			const looked = await look(host.autoPlay, Date.now());
			setAutoPlay(looked?.shown);
			host.autoPlay = looked?.autoPlay ?? host.autoPlay;
			const now: Now = {
				version: room.version,
				host,
				simDay: room.simDay,
				shown: looked?.shown,
				waiting: looked?.waiting,
			};
			if (held?.version !== room.version) {
				held = undefined;
			}
			const settled = await this.settlePeople(now);
			if (settled !== undefined) {
				report.conflicts += settled ? 0 : 1;
				continue;
			}
			const saving = await this.saveInTime(now);
			if (saving !== undefined) {
				report.conflicts += saving ? 0 : 1;
				continue;
			}
			const letGo = (due: Due | undefined) => {
				if (due?.after) {
					({ autoPlay: host.autoPlay, shown: now.shown } = due.after);
				}
			};
			// (What auto play has due while a long sim goes on is let go by.)
			let due = held || host.sim ? undefined : looked?.due;
			if (!due && !held && !host.sim) {
				const step = await stepForServer(() => this.room.readyUps());
				if (step?.run) {
					due = {
						key: step.key,
						at: Date.now(),
						run: step.run,
					};
					if (!safe) {
						// (A device woke it: if it goes down, nobody else may.)
						safe = true;
						await this.room.wakeAt(Date.now() + SAFETY_MS, { again: true });
					}
				} else if (step) {
					now.waiting = true;
				}
			}

			// Moves sent before what is due go first, whenever the server woke. (And
			// with that held up, all of them: one may be what it waits for.)
			const orders = room.orders
				.filter((order) => due === undefined || order.at < due.at)
				.slice(0, MOVES_AT_ONCE);
			if (orders.length > 0) {
				const heard: Heard[] = [];
				for (const order of orders) {
					heard.push(await hear(order, host.people!));
				}
				const alone = heard.findIndex((order) => !isMove(order, host.people!));
				const done = await (alone === 0
					? this.playAsked(now, heard[0]!, report)
					: this.playMoves(
							now,
							alone === -1 ? heard : heard.slice(0, alone),
							report,
						));
				report.conflicts += done ? 0 : 1;
				continue;
			}

			if (host.sim && Date.now() < (this.othersWait() ? turnTill : awakeTill)) {
				letGo(looked?.due);
				report.conflicts += (await this.playNextDay(now, report)) ? 0 : 1;
				continue;
			}

			if (due) {
				const { trying } = host;
				if (
					!this.settled &&
					trying?.what === due.key &&
					trying.times >= GIVE_UP_AFTER &&
					Date.now() < trying.at + TRY_AGAIN_MS
				) {
					held = {
						version: room.version,
						why: "The sim keeps failing.",
						till: trying.at + TRY_AGAIN_MS,
					};
					continue;
				}
				if ((await this.trying(now, due.key)) === undefined) {
					report.conflicts += 1;
					continue;
				}
				const late = Date.now() - due.at;
				if (due.after) {
					setAutoPlay(due.after.shown);
				}
				const people = await this.peopleAfter(host, due.missed);
				const wereAway = awayTids(host.people!);
				const played = await this.playDue(
					host,
					due.run,
					room.simDay,
					looked?.inTime,
				);
				if (await this.waitsForTheirs(played)) {
					continue;
				}
				if (played.payloads.length === 0) {
					// (Again soon, and at once when a GM makes a move.)
					held = {
						version: room.version,
						why: await whyHeld(),
						till: Date.now() + HELD_MS,
					};
					this.settled = true;
					continue;
				}
				if (isRosterBlocked()) {
					// (All it came to is that the boards were settled: the day itself
					// is still to be played.)
					report.conflicts += (await this.savePlayed(now, "server.sim", played))
						? 0
						: 1;
					continue;
				}
				letGo(due);
				played.news.push(
					...newsOfAway(
						awayTids(people).filter((tid) => !wereAway.includes(tid)),
					),
				);
				if (played.rest) {
					host.sim = { rest: played.rest };
				}
				if (
					!(await this.savePlayed(
						now,
						"server.sim",
						played,
						this.keepPeople(host, people),
					))
				) {
					report.conflicts += 1;
					continue;
				}
				report.did.push(due.key);
				this.logSim(due.key, played, { late: Math.round(late) });
				continue;
			}

			const told = host.sim
				? {}
				: await this.lookForNews(now, held ? undefined : looked);
			if (told.saved !== undefined) {
				report.conflicts += told.saved ? 0 : 1;
				continue;
			}
			await this.tellNews(host);

			// Nothing left to do till this.
			let next = Math.min(
				looked?.next ?? Infinity,
				told.next ?? Infinity,
				nextLate(host.late) ?? Infinity,
			);
			if (held) {
				if (looked?.due) {
					({ autoPlay: host.autoPlay, shown: now.shown } = heldUp(
						looked,
						held.why,
					));
				}
				now.waiting = true;
				// (On the minute: however many wake-ups ask for it, it is one.)
				next = Math.ceil(held.till / 60_000) * 60_000;
			}
			if (host.sim) {
				next = Date.now() + 1000;
			} else if (
				next < Date.now() + SOON_MS &&
				Date.now() < awakeTill &&
				!this.othersWait()
			) {
				if (
					!same(
						[host.autoPlay?.step, host.late, host.people],
						[room.host.autoPlay?.step, room.host.late, room.host.people],
					)
				) {
					// (Since when it waits, and what of its time is used up, is in the
					// room before it does.)
					report.conflicts += (await this.save(now)) ? 0 : 1;
					continue;
				}
				await this.waitTill(next);
				held = undefined;
				continue;
			}
			if (this.settled) {
				delete host.trying;
			}

			// The next wake-up is asked for BEFORE saying this one is done, so one
			// is always on its way.
			const nextAt = Math.ceil(Math.min(next, nextDaily(Date.now() + SOON_MS)));
			// (Asked for already - unless that one came long before its time, and is
			// what this is: then there's none left.)
			const tooEarly = alarms.includes(nextAt);
			if (nextAt !== room.host.wakeAt || tooEarly) {
				await this.room.wakeAt(nextAt, {
					again: tooEarly,
					early: nextAt - Date.now() > ASLEEP_AFTER_MS ? EARLY_MS : 0,
				});
			}
			host.wakeAt = nextAt;
			const oldCopy = host.copy.before;
			const copying =
				(this.packing && this.unsavedVersions > 0) ||
				this.unsavedVersions >= COPY_EVERY_VERSIONS ||
				this.unsavedBytes >= COPY_EVERY_BYTES ||
				isOld(host.copy, room.version, COPY_EVERY_VERSIONS);
			if (copying) {
				const packed = await packCopy(room.version);
				// (The one before stays till the next: somebody may be opening it.)
				host.copy = {
					version: room.version,
					path: await this.room.saveCopy(room.version, packed),
					before: host.copy.path,
					at: Date.now(),
				};
				report.did.push(`copy ${Math.round(packed.length / 1000)} kB`);
			}
			// (Not in the middle of something: it can wait.)
			if (!host.sim && !this.othersWait()) {
				Object.assign(host, await this.renewDoor(host, room.version));
			}
			const news = toTell(now, this.ownerKey).told !== host.told;
			if ((news || !same(host, room.host)) && !(await this.save(now))) {
				report.conflicts += 1;
				continue;
			}
			if (copying) {
				this.unsavedVersions = 0;
				this.unsavedBytes = 0;
				if (oldCopy !== undefined) {
					await this.room.dropCopy(oldCopy);
				}
			}
			report.nextAt = nextAt;
			report.held = held?.why;
			return report;
		}
		throw new Error("The server went round in circles");
	}

	private logSim(
		what: string,
		{ records, payloads, games }: Played,
		more: Record<string, unknown> = {},
	) {
		this.log("sim", {
			what,
			...more,
			records,
			versions: payloads.length,
			kb: Math.round(payloads.reduce((n, p) => n + p.length, 0) / 1000),
			games: games.length,
		});
	}

	// A full copy as of now, for another build of the game to open: it upgrades
	// the copy, and what comes on top of it should be from after that.
	async packUp() {
		this.packing = true;
		try {
			await this.wake();
		} finally {
			this.packing = false;
		}
	}

	// Plays moves, first sent first, and saves them with their answers. False:
	// the room has moved on, and none of it happened.
	private async playMoves(now: Now, orders: Heard[], report: WakeReport) {
		const { host } = now;
		const times = await this.trying(now, `moves:${orders[0]!.id}`);
		if (times === undefined) {
			return false;
		}
		// (One that brings servers down is found by going one at a time.)
		const batch = times > 1 ? orders.slice(0, 1) : orders;
		if (times > GIVE_UP_AFTER) {
			this.broken.set(batch[0]!.id, CANT_PLAY);
		}
		const answers: Save["answers"] = [];
		const turn = this.turnOf(host);
		let broke = false;
		this.waitForGms(host);
		const played = await play(async () => {
			for (const order of batch) {
				if (!isMove(order, turn.people)) {
					// (Its own turn is next: whose it is was only just given a level.)
					return;
				}
				turn.people = whoIsHere(order, turn.people);
				const { id } = order;
				const why = whyNot(order, turn.people, host.sim !== undefined);
				const known: OrderAnswer | undefined =
					why === undefined ? this.broken.get(id) : { ok: false, why };
				if (known) {
					answers.push({ id, answer: known });
					continue;
				}
				const outcome = await asMoveOf(
					personOf(turn.people, order)?.id,
					labelOf(order),
					() => playOrder(order, turn),
				);
				if (outcome.broke) {
					this.broken.set(id, outcome.answer);
					broke = true;
					return;
				}
				answers.push({ id, answer: outcome.answer });
			}
		}, now.simDay);
		if (broke) {
			// (Again from the room, without it.)
			this.throwAway();
			return true;
		}
		if (await this.waitsForTheirs(played)) {
			return true;
		}
		const version = now.version + played.payloads.length;
		for (const { answer } of answers) {
			if (answer.ok) {
				answer.version = version;
			}
		}
		if (
			!(await this.savePlayed(now, "server.moves", played, {
				answers,
				...this.keep(host, turn),
			}))
		) {
			return false;
		}
		report.did.push(`${batch.length} moves`);
		this.log("moves", {
			moves: batch.length,
			records: played.records,
			versions: played.payloads.length,
		});
		return true;
	}

	// What orders leave behind besides the league, for the same save.
	private keep(
		host: HostState,
		{ people, boards }: Turn,
	): Pick<Save, "people" | "boards"> {
		return { boards, ...this.keepPeople(host, people) };
	}
	private keepPeople(host: HostState, people: People): Pick<Save, "people"> {
		const shown = shownPeople(people);
		const news = !same(shown, shownPeople(host.people!));
		host.people = people;
		return news ? { people: shown } : {};
	}

	private waitForGms({ people }: HostState) {
		setNobodyWaitsFor(people ? awayTids(people) : []);
		setGmsToAlert(people ? shownPeople(people).teams : {});
	}

	// Who is who once the league has gone on without them.
	private async peopleAfter(
		{ people }: HostState,
		missed: Missed | undefined,
	): Promise<People> {
		if (!missed) {
			return people!;
		}
		const { readyFor, tids } = missed;
		const ready = readyFor
			? readyTeamTids(
					await this.room.readyUps(),
					[...tids],
					readyFor.stageKey,
					readyFor.step,
				)
			: [];
		const uids = people!.list
			.filter(isGm)
			.flatMap(({ devices }) => devices.flatMap(({ uid }) => uid ?? []));
		return noteMissed(
			people!,
			{ ...missed, tids: tids.filter((tid) => !ready.includes(tid)) },
			await this.room.lastSeen(uids),
		);
	}

	// Has the league go on, with the game deciding for whoever doesn't.
	private async playDue(
		{ people }: HostState,
		run: () => Promise<void>,
		simDay: SimDayClaimDoc | undefined,
		inTime?: Look["inTime"],
	) {
		const decisions = await decisionsFor({ people: people!, inTime }, () =>
			this.room.faBoards(),
		);
		clearRosterBlockNotice();
		return play(() => withGameDeciding(decisions, run), simDay);
	}

	private turnOf(host: HostState): Turn {
		return {
			people: host.people!,
			ownerKey: this.ownerKey,
			devicesCalled: (id) => this.room.devicesCalled(id),
			putPhone: (uid, push) => this.room.putPhone(uid, push),
			boards: new Boards(this.room),
		};
	}

	// Who is who is known, and theirs are the teams the computer keeps its hands
	// off: in a league from before there were people, and whatever has been done
	// to its teams since. Undefined: that's so. False: the room has moved on.
	private async settlePeople(now: Now): Promise<boolean | undefined> {
		const { host } = now;
		if (!host.people) {
			host.people = peopleBefore(
				host.seats ?? (await this.room.gms()),
				host.commissioner,
			);
			delete host.seats;
			delete host.commissioner;
			return this.save(now, { people: shownPeople(host.people) });
		}
		const people = await teamsFor(host.people);
		if (people === host.people && hasItsTeams(people)) {
			return;
		}
		const times = await this.trying(now, "people");
		if (times === undefined) {
			return false;
		}
		const turn = this.turnOf(host);
		turn.people = people;
		const played = await play(() => setTeams(people, host.people), now.simDay);
		return this.savePlayed(now, "server.people", played, this.keep(host, turn));
	}

	// What only a commissioner may ask for, the same way, one at a time.
	private async playAsked(now: Now, order: Heard, report: WakeReport) {
		const { host } = now;
		const { id, name, param, call } = order;
		const answer = async (
			answer: OrderAnswer,
			action = "server",
			played: Pick<Played, "payloads" | "games" | "simDay" | "reveal"> &
				Partial<Pick<Played, "news">> = {
				payloads: [],
				games: [],
			},
			more: Pick<Save, "people" | "boards" | "saves"> = {},
		) => {
			const answers = [{ id, answer }];
			if (!(await this.savePlayed(now, action, played, { answers, ...more }))) {
				return false;
			}
			report.did.push(action);
			return true;
		};

		const why = whyNot(order, host.people!, host.sim !== undefined);
		if (why !== undefined) {
			return answer({ ok: false, why });
		}
		const broken = this.broken.get(id);
		if (broken) {
			return answer(broken);
		}
		const times = await this.trying(now, `asked:${id}`);
		if (times === undefined) {
			return false;
		}
		if (times > GIVE_UP_AFTER) {
			return answer(CANT_PLAY);
		}
		if (name === "rewind") {
			return this.rewind(now, order, answer);
		}
		const turn = this.turnOf(host);
		turn.people = whoIsHere(order, turn.people);
		if (name === "autoPlay" || name === "moreTime") {
			const before = host.autoPlay;
			try {
				host.autoPlay =
					name === "autoPlay"
						? setSchedule(before, param)
						: withMoreTime(before, param);
			} catch (error) {
				return answer({ ok: false, why: (error as Error).message });
			}
			const played = await play(
				() => endHeldDay(before, host.autoPlay!),
				now.simDay,
			);
			if (await this.waitsForTheirs(played)) {
				return true;
			}
			// (What it comes to is worked out next turn, and told then.)
			return answer(
				{ ok: true },
				"server.autoPlay",
				played,
				this.keep(host, turn),
			);
		}
		if (name === "discord") {
			try {
				if (param === null) {
					await this.discord.disconnect();
					delete host.discord;
				} else {
					host.discord = await this.discord.connect(
						String(param),
						await this.room.name(),
					);
				}
			} catch (error) {
				return answer({ ok: false, why: (error as Error).message });
			}
			return answer({ ok: true }, "server", undefined, this.keep(host, turn));
		}
		if (isStop(call!)) {
			delete host.sim;
			return answer(
				{ ok: true, version: now.version },
				"server.stop",
				undefined,
				this.keep(host, turn),
			);
		}

		let outcome: Outcome;
		this.waitForGms(host);
		const played = await this.playDue(
			host,
			async () => {
				outcome = await asMoveOf(
					personOf(turn.people, order)?.id,
					labelOf(order),
					() => playOrder(order, turn),
				);
			},
			now.simDay,
		);
		if (outcome!.broke) {
			this.broken.set(id, outcome!.answer);
			// (Again from the room, without it.)
			this.throwAway();
			return true;
		}
		if (await this.waitsForTheirs(played)) {
			return true;
		}
		delete host.stopped;
		if (played.rest) {
			host.sim = { rest: played.rest, tid: call!.tid, own: call!.own };
			// (If this server goes down, nobody may be there to wake another.)
			await this.room.wakeAt(Date.now() + SAFETY_MS, { again: true });
		}
		const action = `${call!.type}.${call!.name}`;
		const said = outcome!.answer;
		if (said.ok) {
			said.version = now.version + played.payloads.length;
		}
		const done = await answer(said, action, played, this.keep(host, turn));
		if (done) {
			this.logSim(action, played);
		}
		return done;
	}

	// One more day of a long sim.
	private async playNextDay(now: Now, report: WakeReport) {
		const { host, version } = now;
		const sim = host.sim!;
		const asked: Asked = { said: [] };
		const end = (why: Said | undefined) => {
			delete host.sim;
			if (why) {
				host.stopped = { at: Date.now(), ...why };
			}
		};
		const run = nextDayOf(sim, asked);
		if (!run) {
			end(undefined);
			return this.save(now);
		}
		const times = await this.trying(now, `day:${version}`);
		if (times === undefined) {
			return false;
		}
		if (times > GIVE_UP_AFTER) {
			end({ type: "error", text: "The sim keeps failing." });
			return this.savePlayed(now, "server", { payloads: [], games: [] });
		}
		const played = await this.playDue(host, run, now.simDay);
		if (await this.waitsForTheirs(played)) {
			return true;
		}
		if (played.rest && played.payloads.length > 0) {
			host.sim = { ...sim, rest: played.rest };
		} else {
			end(
				asked.said.findLast(({ type }) => type === "error" || type === "info"),
			);
		}
		if (!(await this.savePlayed(now, "server.sim", played))) {
			return false;
		}
		report.did.push(`day:${version}`);
		this.logSim("day", played);
		return true;
	}
}
