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

import type { SyncedAutoPlay } from "../src/common/types.ts";
import { look, whyHeld, type RoomAutoPlay } from "./autoPlay.ts";
import {
	applyVersion,
	noteSaved,
	openCopy,
	packCopy,
	play,
	setAutoPlay,
	type Played,
} from "./league.ts";
import { playOrder, type Answer, type Order } from "./orders.ts";

export type HostState = {
	// Goes up with every write of it: one made from an older one is refused.
	n: number;
	autoPlay?: RoomAutoPlay;
	// The newest full copy of the league.
	copy: { version: number; path: string; before?: string };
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
};

export type Save = {
	// Made on top of this version.
	from: number;
	action: string;
	payloads: string[];
	answers: { id: string; answer: Answer }[];
	host: HostState;
	shown?: SyncedAutoPlay;
	games: Played["games"];
};

export interface Room {
	read(): Promise<RoomNow>;
	fetchVersion(
		version: number,
	): Promise<{ action: string; serialized: string } | undefined>;
	// False: the room has moved on since it was read, and nothing was saved.
	save(save: Save): Promise<boolean>;
	fetchCopy(path: string): Promise<Uint8Array>;
	saveCopy(version: number, packed: Uint8Array): Promise<string>;
	dropCopy(path: string): Promise<void>;
	// (`again`: the one asked for before has already come.)
	wakeAt(at: number, again?: boolean): Promise<void>;
}

// A new full copy once this many versions, or this much of them, are on top of
// the last one: opening the league goes through them all.
const COPY_EVERY_VERSIONS = 40;
const COPY_EVERY_BYTES = 6_000_000;
// Closer than this, it stays up for what is next. (A wake-up can come a little
// early, and one that went back to sleep then would have none on its way.)
const SOON_MS = 5000;
// Asked for a wake-up at most this far ahead (Cloud Tasks takes 30 days).
const FARTHEST_MS = 7 * 24 * 60 * 60_000;
const MOVES_AT_ONCE = 50;
// A move that has brought down this many servers in a row is refused, and a
// sim is tried again only now and then (it may be the servers, not the sim: a
// league is never stopped for good by it).
const GIVE_UP_AFTER = 3;
const TRY_AGAIN_MS = 10 * 60_000;
// When what is due can't be simmed - a GM's roster is over - it's tried again.
const HELD_MS = 60_000;

const inOrder = (value: unknown) =>
	JSON.stringify(value, (_key, v) =>
		v && typeof v === "object" && !Array.isArray(v)
			? Object.fromEntries(
					Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)),
				)
			: v,
	);
const same = (a: unknown, b: unknown) => inOrder(a) === inOrder(b);

export type WakeReport = {
	did: string[];
	version: number;
	nextAt?: number;
	// Why what is due hasn't been simmed.
	held?: string;
	openedInMs?: number;
	conflicts: number;
};

export class LeagueHost {
	// The version the copy in memory is at; undefined: there's none.
	private at: number | undefined;
	private unsavedVersions = 0;
	private unsavedBytes = 0;
	private settled = false;
	private broken = new Set<string>();
	private packing = false;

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
				throw new Error(`Version ${version} can't be read`);
			}
			await applyVersion(version, delta.action, delta.serialized);
			this.at = version;
			this.unsavedVersions += 1;
			this.unsavedBytes += delta.serialized.length;
		}
	}

	// (A copy with changes the room hasn't got is never played on.)
	private throwAway() {
		this.at = undefined;
	}

	private async save(save: Save) {
		let saved = false;
		try {
			saved = await this.room.save(save);
		} catch (error) {
			// (It may be in the room all the same.)
			this.throwAway();
			throw error;
		}
		if (!saved) {
			this.throwAway();
			return false;
		}
		const version = save.from + save.payloads.length;
		if (save.payloads.length > 0) {
			await noteSaved(version);
			this.unsavedVersions += save.payloads.length;
			this.unsavedBytes += save.payloads.reduce((n, p) => n + p.length, 0);
		}
		this.at = version;
		return true;
	}

	private saveHost(from: number, host: HostState, shown?: SyncedAutoPlay) {
		return this.save({
			from,
			action: "",
			payloads: [],
			answers: [],
			host,
			shown,
			games: [],
		});
	}

	// The first thing a new server does is write down what it is about to try.
	// How many have by now; undefined: the room has moved on.
	private async trying(from: number, host: HostState, what: string) {
		if (this.settled) {
			return 0;
		}
		const times = host.trying?.what === what ? host.trying.times + 1 : 1;
		host.trying = { what, times, at: Date.now() };
		return (await this.saveHost(from, host)) ? times : undefined;
	}

	// `alarms`: the wake-ups this one is, by when each was asked for.
	async wake(alarms: readonly number[] = []): Promise<WakeReport> {
		const report: WakeReport = { did: [], version: 0, conflicts: 0 };
		// What is due but can't be simmed as the league stands at this version.
		let held: { version: number; why: string; till: number } | undefined;
		for (let turn = 0; turn < 500; turn++) {
			const room = await this.room.read();
			const started = performance.now();
			const cold = this.at === undefined;
			await this.bringUpToDate(room);
			if (cold) {
				report.openedInMs = Math.round(performance.now() - started);
			}
			report.version = room.version;
			const host = { ...room.host };

			const looked = await look(host.autoPlay, Date.now());
			setAutoPlay(looked?.shown);
			host.autoPlay = looked?.autoPlay ?? host.autoPlay;
			if (held?.version !== room.version) {
				held = undefined;
			}
			const due = held ? undefined : looked?.due;

			// Moves sent before what is due go first, whenever the server woke. (And
			// with that held up, all of them: one may be what it waits for.)
			const orders = room.orders
				.filter((order) => due === undefined || order.at < due.at)
				.slice(0, MOVES_AT_ONCE);
			if (orders.length > 0) {
				if (!(await this.playMoves(room, host, orders, report))) {
					report.conflicts += 1;
				}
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
				if ((await this.trying(room.version, host, due.key)) === undefined) {
					report.conflicts += 1;
					continue;
				}
				const late = Date.now() - due.at;
				const played = await play(due.run);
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
				delete host.trying;
				if (
					!(await this.save({
						from: room.version,
						action: "server.sim",
						payloads: played.payloads,
						answers: [],
						host,
						shown: looked!.shown,
						games: played.games,
					}))
				) {
					report.conflicts += 1;
					continue;
				}
				this.settled = true;
				report.did.push(due.key);
				this.log("sim", {
					what: due.key,
					late: Math.round(late),
					records: played.records,
					versions: played.payloads.length,
					kb: Math.round(
						played.payloads.reduce((n, p) => n + p.length, 0) / 1000,
					),
					games: played.games.length,
				});
				continue;
			}

			// Nothing left to do till this.
			let next = looked?.next;
			if (held) {
				host.autoPlay = { ...host.autoPlay!, held: held.why };
				// (On the minute: however many wake-ups ask for it, it is one.)
				next = Math.ceil(held.till / 60_000) * 60_000;
			}
			if (next !== undefined && next < Date.now() + SOON_MS) {
				await this.pause(next - Date.now());
				held = undefined;
				continue;
			}
			if (this.settled) {
				delete host.trying;
			}

			// The next wake-up is asked for BEFORE saying this one is done, so one
			// is always on its way.
			const nextAt =
				next === undefined
					? undefined
					: Math.ceil(Math.min(next, Date.now() + FARTHEST_MS));
			// (Asked for already - unless that one came long before its time, and is
			// what this is: then there's none left.)
			const tooEarly = nextAt !== undefined && alarms.includes(nextAt);
			if (nextAt !== undefined && (nextAt !== room.host.wakeAt || tooEarly)) {
				await this.room.wakeAt(nextAt, tooEarly);
			}
			if (nextAt === undefined) {
				delete host.wakeAt;
			} else {
				host.wakeAt = nextAt;
			}
			const oldCopy = host.copy.before;
			const copying =
				(this.packing && this.unsavedVersions > 0) ||
				this.unsavedVersions >= COPY_EVERY_VERSIONS ||
				this.unsavedBytes >= COPY_EVERY_BYTES;
			if (copying) {
				const packed = await packCopy(room.version);
				// (The one before stays till the next: somebody may be opening it.)
				host.copy = {
					version: room.version,
					path: await this.room.saveCopy(room.version, packed),
					before: host.copy.path,
				};
				report.did.push(`copy ${Math.round(packed.length / 1000)} kB`);
			}
			if (
				!same(host, room.host) &&
				!(await this.saveHost(room.version, host, looked?.shown))
			) {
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
	private async playMoves(
		room: RoomNow,
		host: HostState,
		orders: Order[],
		report: WakeReport,
	) {
		const times = await this.trying(
			room.version,
			host,
			`moves:${orders[0]!.id}`,
		);
		if (times === undefined) {
			return false;
		}
		// (One that brings servers down is found by going one at a time.)
		const batch = times > 1 ? orders.slice(0, 1) : orders;
		if (times > GIVE_UP_AFTER) {
			this.broken.add(batch[0]!.id);
		}
		const answers: Save["answers"] = [];
		let broke = false;
		const played = await play(async () => {
			for (const order of batch) {
				const answer = this.broken.has(order.id)
					? ({ ok: false, why: "The game couldn't play that move." } as const)
					: await playOrder(order);
				if (!answer) {
					this.broken.add(order.id);
					broke = true;
					return;
				}
				answers.push({ id: order.id, answer });
			}
		});
		if (broke) {
			// (Again from the room, without it.)
			this.throwAway();
			return true;
		}
		delete host.trying;
		if (
			!(await this.save({
				from: room.version,
				action: "server.moves",
				payloads: played.payloads,
				answers,
				host,
				games: played.games,
			}))
		) {
			return false;
		}
		this.settled = true;
		report.did.push(`${batch.length} moves`);
		this.log("moves", {
			moves: batch.length,
			records: played.records,
			versions: played.payloads.length,
		});
		return true;
	}
}
