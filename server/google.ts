// THE ROOM ON GOOGLE, as the server reads and writes it: Firestore for the
// league's versions and the moves, Cloud Storage for the full copies, Cloud
// Tasks for being woken at a time. Over their plain web addresses: nothing to
// install, and nothing to load before a sleeping server can start.
//
// The documents are the ones the game's devices already use
// (src/worker/core/sync/FirebaseTransport.ts), so today's game can be in a
// room a server runs.

import {
	LOTTERY_LEAD_MS,
	LOTTERY_PICK_MS,
	lotteryOver,
} from "../src/common/draftTimes.ts";
import type { OnlinePeople } from "../src/common/leaguePeople.ts";
import {
	SERVER_ID,
	SERVER_NAME,
	type LeagueOnServer,
	type PhonePush,
} from "../src/common/leagueServer.ts";
import type {
	OnlineAbout,
	OnlineGms,
	OnlineSaves,
} from "../src/common/onlineLeague.ts";
import { readersOf } from "./people.ts";
import { ANSWER_KEPT_MS, ttlAtMsFor } from "../src/common/syncRetention.ts";
import type { DiscordRoom } from "../src/worker/core/sync/discord.ts";
import { glanceIdOf } from "../src/worker/core/sync/glance.ts";
import {
	LIVE_HOLD_LEASE_MS,
	LIVE_HOLD_MOST_MS,
} from "../src/worker/core/sync/liveHoldLease.ts";
import {
	askForCall,
	call,
	GoogleError,
	Storage,
	type Google,
} from "./googleCalls.ts";
import {
	NoLeague,
	type HostState,
	type Room,
	type RoomNow,
	type Save,
	type Tell,
} from "./host.ts";
import { deviceIdOf } from "./key.ts";
import type { DevicesCopy } from "./league.ts";
import type { Phone } from "./news.ts";
import { ENDED_KEPT_MS } from "./saves.ts";

const CHUNK = 700_000;
// A commit is refused over 10 MiB, or 500 writes.
const COMMIT_LIMIT = 8_000_000;
const DELETES_AT_ONCE = 200;
// (As functions/hold.js: a device that says for longer than this that it's in
// the middle of a game has gone dark.)

// Firestore's way of writing a value down.
type Value = Record<string, any>;
const toValue = (value: unknown): Value => {
	if (value === null || value === undefined) {
		return { nullValue: null };
	}
	if (value instanceof Date) {
		return { timestampValue: value.toISOString() };
	}
	if (value instanceof Uint8Array) {
		return { bytesValue: Buffer.from(value).toString("base64") };
	}
	switch (typeof value) {
		case "string":
			return { stringValue: value };
		case "boolean":
			return { booleanValue: value };
		case "number":
			return Number.isInteger(value)
				? { integerValue: String(value) }
				: { doubleValue: value };
	}
	return Array.isArray(value)
		? { arrayValue: { values: value.map(toValue) } }
		: { mapValue: { fields: toFields(value as object) } };
};
const toFields = (value: object): Record<string, Value> =>
	Object.fromEntries(
		Object.entries(value)
			.filter(([, v]) => v !== undefined)
			.map(([key, v]) => [key, toValue(v)]),
	);
const fromValue = (value: Value): any => {
	const [kind, v] = Object.entries(value)[0]!;
	switch (kind) {
		case "integerValue":
		case "doubleValue":
			return Number(v);
		case "timestampValue":
			return Date.parse(v);
		case "nullValue":
			return undefined;
		case "arrayValue":
			return (v.values ?? []).map(fromValue);
		case "mapValue":
			return fromFields(v.fields);
	}
	return v;
};
const fromFields = (fields: Record<string, Value> = {}): any =>
	Object.fromEntries(
		Object.entries(fields).map(([key, v]) => [key, fromValue(v)]),
	);

type Write = Record<string, any>;

// Beside the league's own files (rooms/), which go with it.
const saveFile = (id: string) => `saves/${id}.gz`;
const endedFile = (code: string) => `saves/${code}/ended.json`;

export class GoogleRoom implements Room {
	private google: Google;
	readonly code: string;
	private storage: Storage;
	private stamps: { state?: string; host?: string; simDay?: string } = {};
	private n = 0;
	// What this server has done with the database, for working out its cost.
	readonly used = { reads: 0, writes: 0, deletes: 0, bytes: 0 };

	constructor(google: Google, code: string) {
		this.google = google;
		this.code = code;
		this.storage = new Storage(google);
	}

	private get root() {
		return `projects/${this.google.project}/databases/(default)/documents`;
	}

	private get league() {
		return `${this.root}/leagues/${this.code}`;
	}

	private async firestore(path: string, body?: unknown): Promise<any> {
		const host = this.google.hosts?.firestore;
		const response = await call(
			`${host ? `http://${host}` : "https://firestore.googleapis.com"}/v1/`,
			host !== undefined,
			path,
			{ body: body === undefined ? undefined : JSON.stringify(body) },
		);
		return response.json();
	}

	// Documents of the room, in the order asked for.
	private async docs(names: string[]) {
		this.used.reads += names.length;
		const full = names.map((name) => `${this.league}/${name}`);
		const found: any[] = await this.firestore(`${this.root}:batchGet`, {
			documents: full,
		});
		const byName = new Map(
			found.flatMap(({ found }) => (found ? [[found.name, found]] : [])),
		);
		return full.map((name) => {
			const doc = byName.get(name);
			return doc
				? { data: fromFields(doc.fields), updateTime: doc.updateTime as string }
				: undefined;
		});
	}

	// All of the writes or none. False: one of them had to be made on top of
	// something that isn't there any more.
	private async commit(writes: Write[]): Promise<string[] | undefined> {
		try {
			const body = { writes };
			const { writeResults, commitTime } = await this.firestore(
				`${this.root}:commit`,
				body,
			);
			this.used.writes += writes.filter((w) => !w.delete).length;
			this.used.deletes += writes.filter((w) => w.delete).length;
			return writeResults.map((r: any) => r.updateTime ?? commitTime);
		} catch (error) {
			if (
				error instanceof GoogleError &&
				/FAILED_PRECONDITION|ABORTED|NOT_FOUND|ALREADY_EXISTS/.test(error.body)
			) {
				return undefined;
			}
			throw error;
		}
	}

	private set(
		name: string,
		data: object,
		{ merge, on }: { merge?: boolean; on?: string | null } = {},
	): Write {
		return {
			update: {
				name: `${this.league}/${name}`,
				fields: toFields({ holderId: SERVER_ID, ...data }),
			},
			...(merge
				? { updateMask: { fieldPaths: ["holderId", ...Object.keys(data)] } }
				: {}),
			updateTransforms: [
				{ fieldPath: "updatedAt", setToServerValue: "REQUEST_TIME" },
			],
			// null: only if there's nothing there.
			...(on === undefined
				? {}
				: {
						currentDocument:
							on === null ? { exists: false } : { updateTime: on },
					}),
		};
	}

	async read(): Promise<RoomNow> {
		const [[state, host, simDay], pending] = await Promise.all([
			this.docs(["control/v2state", "control/host", "control/simDay"]),
			this.firestore(`${this.league}:runQuery`, {
				structuredQuery: {
					from: [{ collectionId: "orders" }],
					where: {
						unaryFilter: { field: { fieldPath: "answer" }, op: "IS_NULL" },
					},
				},
			}) as Promise<any[]>,
		]);
		if (!host) {
			throw new NoLeague(`No server runs the room ${this.code}`);
		}
		this.stamps = {
			state: state?.updateTime,
			host: host.updateTime,
			simDay: simDay?.updateTime,
		};
		const orders = pending.flatMap(({ document }) => {
			if (!document) {
				return [];
			}
			const { tid, name, param, key, uid, at } = fromFields(document.fields);
			return [
				{
					id: document.name.split("/").at(-1) as string,
					tid,
					name,
					param: typeof param === "string" ? JSON.parse(param) : undefined,
					key: typeof key === "string" ? key : undefined,
					uid: typeof uid === "string" ? uid : undefined,
					at,
				},
			];
		});
		this.used.reads += Math.max(1, orders.length);
		orders.sort((a, b) => a.at - b.at || (a.id < b.id ? -1 : 1));
		const saved: HostState = JSON.parse(host.data.json);
		this.n = saved.n;
		return {
			version: state?.data.version ?? 0,
			host: saved,
			orders,
			simDay: simDay?.data,
		};
	}

	// What its owner sees of it. Undefined: no server runs it.
	async glance(): Promise<LeagueOnServer | undefined> {
		const [host, state, about, gms] = await this.docs([
			"control/host",
			"control/v2state",
			"control/about",
			"control/gms",
		]);
		if (!host) {
			return undefined;
		}
		const { autoPlay }: HostState = JSON.parse(host.data.json);
		const { name, season, phase } = JSON.parse(about?.data.json ?? "{}");
		const teams: OnlineGms = gms?.data.teams ?? {};
		return {
			code: this.code,
			about: about && { name, season, phase },
			gms: Object.values(teams)
				.map((gm) => gm.name)
				.filter((name) => name !== ""),
			at: state?.data.at,
			autoPlay: autoPlay?.enabled === true && autoPlay.paused === undefined,
		};
	}

	async fetchVersion(version: number) {
		const [first] = await this.docs([`control/v2delta_${version}_0`]);
		if (!first) {
			return undefined;
		}
		const { data } = first;
		const rest = await this.docs(
			Array.from(
				{ length: data.chunkCount - 1 },
				(_, i) => `control/v2delta_${version}_${i + 1}`,
			),
		);
		let serialized: string = data.data;
		for (const chunk of rest) {
			if (
				chunk?.data.authorId !== data.authorId ||
				chunk?.data.chunkCount !== data.chunkCount
			) {
				return undefined;
			}
			serialized += chunk!.data.data;
		}
		return { action: data.action as string, serialized };
	}

	async readyUps() {
		const [ready] = await this.docs(["control/draftReady"]);
		return ready?.data.ready ?? {};
	}

	async draftBoards() {
		const [boards] = await this.docs(["private/boards"]);
		return boards?.data.draft ?? {};
	}
	async faBoards() {
		const [boards] = await this.docs(["private/boards"]);
		return boards?.data.fa ?? {};
	}

	async gms(): Promise<OnlineGms> {
		const [gms] = await this.docs(["control/gms"]);
		return gms?.data.teams ?? {};
	}

	async lastSeen(uids: string[]) {
		const seen: Record<string, number> = {};
		const members =
			uids.length > 0
				? await this.docs(uids.map((uid) => `members/${uid}`))
				: [];
		for (const [i, member] of members.entries()) {
			const at = member?.data.seenAt;
			if (typeof at === "number") {
				seen[uids[i]!] = at;
			}
		}
		return seen;
	}

	// (In a part of the room its rules say nothing of, so no device can read it.)
	async phones(uids: string[]) {
		const found = await this.docs([
			...uids.map((uid) => `private/phone_${uid}`),
			...uids.map((uid) => `members/${uid}`),
		]);
		const phones: Record<string, Phone> = {};
		for (const [i, uid] of uids.entries()) {
			const push: PhonePush | undefined = found[i]?.data.push;
			const { gameHold, gameHoldAt, gameHoldSince, gameHoldGid } =
				found[uids.length + i]?.data ?? {};
			const now = Date.now();
			const inGame =
				gameHold === true &&
				now - gameHoldAt < LIVE_HOLD_LEASE_MS &&
				now - gameHoldSince < LIVE_HOLD_MOST_MS;
			phones[uid] = {
				push,
				inGame,
				...(inGame && typeof gameHoldGid === "number"
					? { gid: gameHoldGid }
					: {}),
			};
		}
		return phones;
	}

	async putPhone(uid: string, push: PhonePush | undefined) {
		await this.commit([
			push
				? this.set(`private/phone_${uid}`, { push })
				: { delete: `${this.league}/private/phone_${uid}` },
		]);
	}

	async discord(): Promise<DiscordRoom | undefined> {
		const [discord] = await this.docs(["private/discord"]);
		return discord && JSON.parse(discord.data.json);
	}

	async putDiscord(discord: DiscordRoom | undefined) {
		await this.commit([
			discord
				? this.set("private/discord", { json: JSON.stringify(discord) })
				: { delete: `${this.league}/private/discord` },
		]);
	}

	async name(): Promise<string> {
		const [about] = await this.docs(["control/about"]);
		return JSON.parse(about?.data.json ?? "{}").name ?? "";
	}

	async devicesCalled(id: string) {
		const found: any[] = await this.firestore(`${this.league}:runQuery`, {
			structuredQuery: {
				select: { fields: [{ fieldPath: "name" }] },
				from: [{ collectionId: "members" }],
				where: {
					fieldFilter: {
						field: { fieldPath: "id" },
						op: "EQUAL",
						value: toValue(id),
					},
				},
				limit: 20,
			},
		});
		this.used.reads += Math.max(1, found.length);
		// (What a device says its ID is: only its uid makes it so.)
		return found.flatMap(({ document }) => {
			const uid: string | undefined = document?.name.split("/").at(-1);
			return uid !== undefined && deviceIdOf(uid) === id
				? [{ uid, name: fromFields(document.fields).name }]
				: [];
		});
	}

	private authority({ autoPlay: shown, server }: Tell): Write {
		// (Nulls where there's nothing, as a device writes it: a merge would
		// keep what was there.)
		return this.set("control/authority", {
			holderName: SERVER_NAME,
			server: { url: this.google.wakeUrl, ...server },
			autoPlay: shown && {
				enabled: shown.enabled,
				nextRunAt: shown.nextRunAt ?? null,
				rules: shown.rules,
				scheduleRules: shown.scheduleRules ?? [],
				stopAfter: null,
				stopAfterSims: null,
				stopAt: null,
				clock: shown.clock
					? { ...shown.clock, toEt: shown.clock.toEt ?? null }
					: null,
				waitsFor: shown.waitsFor ?? null,
				limits: shown.limits ?? null,
				step: shown.step ?? null,
				paused: shown.paused,
			},
		});
	}

	async save({
		from,
		action,
		payloads,
		answers,
		host,
		tell,
		games,
		reveal,
		simDay,
		people,
		readers,
		boards,
		saves,
	}: Save): Promise<boolean> {
		const at = Date.now();
		const chunks: Write[] = [];
		for (const [i, serialized] of payloads.entries()) {
			this.used.bytes += serialized.length;
			const version = from + 1 + i;
			const chunkCount = Math.max(1, Math.ceil(serialized.length / CHUNK));
			for (let index = 0; index < chunkCount; index++) {
				chunks.push(
					this.set(`control/v2delta_${version}_${index}`, {
						version,
						index,
						chunkCount,
						data: serialized.slice(index * CHUNK, (index + 1) * CHUNK),
						authorId: SERVER_ID,
						action,
						at,
						ttlAt: new Date(ttlAtMsFor(at)),
					}),
				);
			}
		}
		for (const { gid, packed } of games) {
			for (let i = 0; i * CHUNK < packed.length; i++) {
				chunks.push(
					this.set(`control/clockGameData_${gid}_${i}`, {
						gid,
						data: packed.slice(i * CHUNK, (i + 1) * CHUNK),
					}),
				);
			}
		}

		const last: Write[] = [];
		if (payloads.length > 0) {
			last.push(
				this.set(
					"control/v2state",
					{
						version: from + payloads.length,
						authorId: SERVER_ID,
						byName: SERVER_NAME,
						at,
						action,
						delta: null,
					},
					{ merge: true, on: this.stamps.state ?? null },
				),
			);
		}
		last.push(
			this.set(
				"control/host",
				{ json: JSON.stringify({ ...host, n: this.n + 1 }) },
				{ on: this.stamps.host },
			),
		);
		const simDayAt = simDay ? last.length : -1;
		if (simDay) {
			last.push(
				this.set("control/simDay", simDay, { on: this.stamps.simDay ?? null }),
			);
		}
		if (tell) {
			last.push(this.authority(tell));
		}
		if (people) {
			last.push(this.set("control/gms", people));
		}
		if (reveal) {
			const startedAt = at + LOTTERY_LEAD_MS;
			last.push(
				this.set("control/lotteryReveal", {
					holderId: SERVER_ID,
					byName: SERVER_NAME,
					active: true,
					season: reveal.season,
					revealed: -1,
					startedAt,
					every: LOTTERY_PICK_MS,
					expiresAt: lotteryOver(startedAt, reveal.picks),
				}),
			);
		}
		if (saves) {
			last.push(this.saveList(saves));
		}
		for (const [doc, field, entries] of [
			[
				"control/clockGames",
				"games",
				Object.fromEntries(
					games.map(({ gid, packed, until }) => [
						gid,
						{ n: Math.ceil(packed.length / CHUNK), until },
					]),
				),
			],
			["control/draftReady", "ready", boards?.ready ?? {}],
			["private/boards", "fa", boards?.wanted ?? {}],
			["private/boards", "draft", boards?.picks ?? {}],
		] as const) {
			const keys = Object.keys(entries);
			if (keys.length > 0) {
				// (Only these entries of it.)
				last.push({
					...this.set(doc, { [field]: entries }),
					updateMask: {
						fieldPaths: [
							"holderId",
							...keys.map((key) => `${field}.\`${key}\``),
						],
					},
				});
			}
		}
		// (A team's own board, where only its own devices can read it.)
		const own: Record<string, object> = {};
		for (const [tid, uids] of Object.entries(readers)) {
			own[tid] = { uids };
		}
		const devices = boards && readersOf(host.people!);
		for (const [field, entries] of [
			["fa", boards?.wanted ?? {}],
			["draft", boards?.picks ?? {}],
		] as const) {
			for (const [key, entry] of Object.entries(entries)) {
				const tid = key.replace("team", "");
				own[tid] = {
					...own[tid],
					uids: devices![Number(tid)] ?? [],
					[field]: entry,
				};
			}
		}
		for (const [tid, data] of Object.entries(own)) {
			last.push(this.set(`boards/${tid}`, data, { merge: true }));
		}
		for (const { id, answer } of answers) {
			last.push({
				update: {
					name: `${this.league}/orders/${id}`,
					fields: toFields({ answer, ttlAt: new Date(at + ANSWER_KEPT_MS) }),
				},
				updateMask: { fieldPaths: ["answer", "ttlAt"] },
				updateTransforms: [
					{ fieldPath: "answeredAt", setToServerValue: "REQUEST_TIME" },
				],
				currentDocument: { exists: true },
			});
		}

		// More than one request takes: what the versions hold goes up ahead of
		// the versions themselves, which nobody looks for till the last request
		// names them. Each of them moves the pointer's stamp on, so none can
		// land once somebody else has saved.
		let group: Write[] = [];
		let size = 0;
		for (const write of chunks) {
			const bytes = JSON.stringify(write).length;
			if (size + bytes > COMMIT_LIMIT) {
				const stamps = await this.commit([
					this.set(
						"control/v2state",
						{},
						{ merge: true, on: this.stamps.state ?? null },
					),
					...group,
				]);
				if (!stamps) {
					return false;
				}
				this.stamps.state = stamps[0];
				last[0]!.currentDocument = { updateTime: stamps[0] };
				group = [];
				size = 0;
			}
			group.push(write);
			size += bytes;
		}
		const stamps = await this.commit([...last, ...group]);
		if (!stamps) {
			return false;
		}
		// (The next save can go on top of this one without reading it back.)
		this.n += 1;
		this.stamps = {
			state: payloads.length > 0 ? stamps[0] : this.stamps.state,
			host: stamps[payloads.length > 0 ? 1 : 0]!,
			simDay: simDay ? stamps[simDayAt] : this.stamps.simDay,
		};
		return true;
	}

	async fetchCopy(path: string) {
		const copy = await this.storage.get(path);
		if (!copy) {
			throw new Error("The league's copy is gone");
		}
		return copy;
	}

	async devicesCopy() {
		const [copy] = await this.docs(["control/copy"]);
		if (!copy) {
			return undefined;
		}
		const { version, generation, pieces } = copy.data;
		const read = async function* (room: GoogleRoom) {
			for (let i = 0; i < pieces; i++) {
				const [piece] = await room.docs([`control/copy_${generation}_${i}`]);
				if (!piece) {
					throw new Error("Part of the devices' copy is missing");
				}
				yield Buffer.from(piece.data.data, "base64");
			}
		};
		return { version: version as number, pieces: read(this), room: this.code };
	}

	async putDevicesCopy({ version, pieces, format, database }: DevicesCopy) {
		const [there] = await this.docs(["control/copy"]);
		const before = there?.data;
		if (
			before?.version > version ||
			(before?.version === version &&
				before.format >= format &&
				before.database >= database)
		) {
			return false;
		}
		const at = Date.now();
		const generation = `${version}_${at.toString(36)}`;
		const names = (generation: string, pieces: number) =>
			Array.from(
				{ length: pieces },
				(_, i) => `control/copy_${generation}_${i}`,
			);
		const its = names(generation, pieces.length);
		for (const [i, piece] of pieces.entries()) {
			await this.commit([this.set(its[i]!, { data: piece })]);
		}
		// (Whoever has the last one goes on from there.)
		const since = before
			? before.version === version
				? before.since
				: before.version + 1
			: 1;
		const put = await this.commit([
			this.set(
				"control/copy",
				{
					generation,
					pieces: pieces.length,
					bytes: pieces.reduce((sum, { length }) => sum + length, 0),
					version,
					since,
					format,
					database,
					at,
				},
				{ on: there?.updateTime ?? null },
			),
		]);
		if (!put) {
			await this.deleteAll(its);
			return false;
		}
		if (before) {
			await this.deleteAll(names(before.generation, before.pieces));
			await this.deleteAll(await this.versionsBefore(since));
		}
		return true;
	}

	async clearGames(now: number) {
		const [list] = await this.docs(["control/clockGames"]);
		const games = Object.entries<{ n: number; until: number }>(
			list?.data.games ?? {},
		).filter(([, { until }]) => until < now);
		if (games.length === 0) {
			return;
		}
		await this.deleteAll(
			games.flatMap(([gid, { n }]) =>
				Array.from(
					{ length: n },
					(_, i) => `control/clockGameData_${gid}_${i}`,
				),
			),
		);
		// (In the mask and not in what is written: gone.)
		await this.commit([
			{
				...this.set("control/clockGames", {}),
				updateMask: {
					fieldPaths: ["holderId", ...games.map(([gid]) => `games.\`${gid}\``)],
				},
			},
		]);
	}

	// (Their names only: reading them would be downloading them.)
	private async names(collection: string, where?: object): Promise<string[]> {
		const found: any[] = await this.firestore(`${this.league}:runQuery`, {
			structuredQuery: {
				select: { fields: [{ fieldPath: "__name__" }] },
				from: [{ collectionId: collection }],
				...(where ? { where } : {}),
				limit: 5000,
			},
		});
		this.used.reads += found.length;
		return found.flatMap(({ document }) =>
			document ? [document.name.slice(this.league.length + 1)] : [],
		);
	}

	private async versionsBefore(version: number) {
		const names = await this.names("control", {
			fieldFilter: {
				field: { fieldPath: "version" },
				op: "LESS_THAN",
				value: toValue(version),
			},
		});
		return names.filter((name) => name.startsWith("control/v2delta_"));
	}

	private async deleteAll(names: string[]) {
		for (let i = 0; i < names.length; i += DELETES_AT_ONCE) {
			await this.commit(
				names
					.slice(i, i + DELETES_AT_ONCE)
					.map((name) => ({ delete: `${this.league}/${name}` })),
			);
		}
	}

	async putAbout(about: OnlineAbout) {
		// (What the league is called is its people's.)
		const [there] = await this.docs(["control/about"]);
		const { name } = JSON.parse(there?.data.json ?? "{}");
		await this.commit([
			this.set("control/about", {
				json: JSON.stringify({ ...about, name: name ?? about.name }),
			}),
		]);
	}

	async begin(host: HostState, people: OnlinePeople, saves: OnlineSaves) {
		const begun = await this.commit([
			this.set("control/host", { json: JSON.stringify(host) }, { on: null }),
			this.set("control/gms", people),
			this.saveList(saves),
		]);
		return begun !== undefined;
	}

	private saveList(saves: OnlineSaves) {
		return this.set("control/saves", { json: JSON.stringify(saves) });
	}

	async saves(): Promise<OnlineSaves> {
		const [list] = await this.docs(["control/saves"]);
		return list ? JSON.parse(list.data.json) : { saves: [], rewinds: [] };
	}

	putSave(id: string, packed: Uint8Array) {
		return this.storage.put(saveFile(id), packed, "application/gzip");
	}

	fetchSave(id: string) {
		return this.storage.get(saveFile(id));
	}

	dropSave(id: string) {
		return this.storage.drop(saveFile(id));
	}

	async savesOfEnded(code: string) {
		return (await this.ended(code))?.saves;
	}

	takeOverSaves(code: string) {
		return this.storage.drop(endedFile(code));
	}

	private async ended(
		code: string,
	): Promise<{ at: number; saves: OnlineSaves } | undefined> {
		const file = await this.storage.get(endedFile(code));
		return file && JSON.parse(Buffer.from(file).toString("utf8"));
	}

	// A league that ended long enough ago: its saves go too.
	async forgetEnded() {
		const ended = await this.ended(this.code);
		if (!ended || ended.at > Date.now() - ENDED_KEPT_MS) {
			return;
		}
		for (const { id } of ended.saves.saves) {
			await this.dropSave(id);
		}
		await this.takeOverSaves(this.code);
	}

	// The league gone, everything of it but its saves, which nobody can delete:
	// they stay a while longer, for the same league put online again. (The host
	// document last: while it is there, its commissioner can ask for this again.)
	async end() {
		if (!(await this.ended(this.code))) {
			const saves = await this.saves();
			const at = Date.now();
			await this.wakeAt(at + ENDED_KEPT_MS + 60_000);
			await this.storage.put(
				endedFile(this.code),
				JSON.stringify({ at, saves }),
				"application/json",
			);
		}
		for (const collection of [
			"orders",
			"members",
			"notifications",
			"changes",
			"private",
			"boards",
			"control",
		]) {
			for (;;) {
				const names = (await this.names(collection)).filter(
					(name) => name !== "control/host",
				);
				if (names.length === 0) {
					break;
				}
				await this.deleteAll(names);
			}
		}
		for (const path of await this.storage.list(`rooms/${this.code}/`)) {
			await this.storage.drop(path);
		}
		await this.commit([
			{ delete: `${this.root}/glance/${await glanceIdOf(this.code)}` },
			{ delete: this.league },
			{ delete: `${this.league}/control/host` },
		]);
	}

	async saveCopy(version: number, packed: Uint8Array) {
		// (Its own name every time: two servers never write the same one.)
		const path = `rooms/${this.code}/${version}-${crypto.randomUUID().slice(0, 8)}.gz`;
		await this.storage.put(path, packed, "application/gzip");
		return path;
	}

	dropCopy(path: string) {
		return this.storage.drop(path);
	}

	async wakeAt(
		at: number,
		{ again = false, early = 0 }: { again?: boolean; early?: number } = {},
	) {
		await askForCall(
			this.google,
			`/wake/${this.code}?at=${at}`,
			at - early,
			`${this.code}-${at}${again ? `-${Date.now()}` : ""}`,
		);
	}
}
