// THE ROOM ON GOOGLE, as the server reads and writes it: Firestore for the
// league's versions and the moves, Cloud Storage for the full copies, Cloud
// Tasks for being woken at a time. Over their plain web addresses: nothing to
// install, and nothing to load before a sleeping server can start.
//
// The documents are the ones the game's devices already use
// (src/worker/core/sync/FirebaseTransport.ts), so today's game can be in a
// room a server runs.

import type { SyncedAutoPlay } from "../src/common/types.ts";
import { ttlAtMsFor } from "../src/common/syncRetention.ts";
import type { HostState, Room, RoomNow, Save } from "./host.ts";

export type Google = {
	project: string;
	bucket: string;
	// Cloud Tasks: which queue, and the address it calls.
	queue: { location: string; name: string };
	wakeUrl: string;
	// Who Cloud Tasks calls as.
	account: string;
	// Where these are, when it isn't Google (the emulators).
	hosts?: { firestore?: string; storage?: string; tasks?: string };
};

// What the server signs as in the room.
export const SERVER_ID = "server";
const SERVER_NAME = "The league's server";

const CHUNK = 700_000;
// A commit is refused over 10 MiB.
const COMMIT_LIMIT = 8_000_000;

let token: { value: string; till: number } | undefined;
const accessToken = async () => {
	if (!token || token.till < Date.now() + 60_000) {
		const response = await fetch(
			"http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
			{ headers: { "Metadata-Flavor": "Google" } },
		);
		const { access_token, expires_in } = (await response.json()) as any;
		token = { value: access_token, till: Date.now() + expires_in * 1000 };
	}
	return token.value;
};

// Firestore's way of writing a value down.
type Value = Record<string, any>;
const toValue = (value: unknown): Value => {
	if (value === null || value === undefined) {
		return { nullValue: null };
	}
	if (value instanceof Date) {
		return { timestampValue: value.toISOString() };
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

export class GoogleError extends Error {
	readonly status: number;
	readonly body: string;

	constructor(what: string, status: number, body: string) {
		super(`${what}: ${status} ${body.slice(0, 300)}`);
		this.status = status;
		this.body = body;
	}
}

export class GoogleRoom implements Room {
	private google: Google;
	private code: string;
	private stamps: { state?: string; host?: string } = {};
	private n = 0;
	// What this server has done with the database, for working out its cost.
	readonly used = { reads: 0, writes: 0, deletes: 0, bytes: 0 };

	constructor(google: Google, code: string) {
		this.google = google;
		this.code = code;
	}

	private async call(
		base: string,
		local: boolean,
		path: string,
		init: {
			method?: string;
			body?: string | Uint8Array<ArrayBuffer>;
			type?: string;
		} = {},
	) {
		const response = await fetch(`${base}${path}`, {
			method: init.method ?? (init.body === undefined ? "GET" : "POST"),
			body: init.body,
			headers: {
				Authorization: `Bearer ${local ? "owner" : await accessToken()}`,
				"Content-Type": init.type ?? "application/json",
			},
		});
		if (!response.ok) {
			throw new GoogleError(
				`${init.method ?? ""} ${path.slice(0, 120)}`,
				response.status,
				await response.text(),
			);
		}
		return response;
	}

	private get root() {
		return `projects/${this.google.project}/databases/(default)/documents`;
	}

	private get league() {
		return `${this.root}/leagues/${this.code}`;
	}

	private async firestore(path: string, body?: unknown): Promise<any> {
		const host = this.google.hosts?.firestore;
		const response = await this.call(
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
		const [[state, host], pending] = await Promise.all([
			this.docs(["control/v2state", "control/host"]),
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
			throw new Error(`No server runs the room ${this.code}`);
		}
		this.stamps = { state: state?.updateTime, host: host.updateTime };
		const orders = pending.flatMap(({ document }) => {
			if (!document) {
				return [];
			}
			const { tid, name, param, at } = fromFields(document.fields);
			return [
				{
					id: document.name.split("/").at(-1) as string,
					tid,
					name,
					param: typeof param === "string" ? JSON.parse(param) : undefined,
					at,
				},
			];
		});
		this.used.reads += Math.max(1, orders.length);
		orders.sort((a, b) => a.at - b.at || (a.id < b.id ? -1 : 1));
		const saved: HostState = JSON.parse(host.data.json);
		this.n = saved.n;
		return { version: state?.data.version ?? 0, host: saved, orders };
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

	private authority(shown: SyncedAutoPlay): Write {
		// (Nulls where there's nothing, as a device writes it: a merge would
		// keep what was there.)
		return this.set("control/authority", {
			holderName: SERVER_NAME,
			autoPlay: {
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
			},
		});
	}

	async save({
		from,
		action,
		payloads,
		answers,
		host,
		shown,
		games,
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
		if (shown) {
			last.push(this.authority(shown));
		}
		if (games.length > 0) {
			last.push({
				...this.set("control/clockGames", {
					games: Object.fromEntries(
						games.map(({ gid, packed, until }) => [
							gid,
							{ n: Math.ceil(packed.length / CHUNK), until },
						]),
					),
				}),
				updateMask: {
					fieldPaths: [
						"holderId",
						...games.map(({ gid }) => `games.\`${gid}\``),
					],
				},
			});
		}
		for (const { id, answer } of answers) {
			last.push({
				update: {
					name: `${this.league}/orders/${id}`,
					fields: toFields({ answer, ttlAt: new Date(ttlAtMsFor(at)) }),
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
		};
		return true;
	}

	private storage(path: string, init?: Parameters<GoogleRoom["call"]>[3]) {
		const host = this.google.hosts?.storage;
		return this.call(
			host ? `http://${host}` : "https://storage.googleapis.com",
			host !== undefined,
			path,
			init,
		);
	}

	async fetchCopy(path: string) {
		const response = await this.storage(
			`/storage/v1/b/${this.google.bucket}/o/${encodeURIComponent(path)}?alt=media`,
		);
		return new Uint8Array(await response.arrayBuffer());
	}

	async saveCopy(version: number, packed: Uint8Array) {
		// (Its own name every time: two servers never write the same one.)
		const path = `rooms/${this.code}/${version}-${crypto.randomUUID().slice(0, 8)}.gz`;
		await this.storage(
			`/upload/storage/v1/b/${this.google.bucket}/o?uploadType=media&name=${encodeURIComponent(path)}`,
			{ method: "POST", body: packed as any, type: "application/gzip" },
		);
		return path;
	}

	async dropCopy(path: string) {
		try {
			await this.storage(
				`/storage/v1/b/${this.google.bucket}/o/${encodeURIComponent(path)}`,
				{ method: "DELETE" },
			);
		} catch (error) {
			if (!(error instanceof GoogleError && error.status === 404)) {
				throw error;
			}
		}
	}

	async wakeAt(at: number, again = false) {
		const { location, name } = this.google.queue;
		const queue = `projects/${this.google.project}/locations/${location}/queues/${name}`;
		const host = this.google.hosts?.tasks;
		try {
			await this.call(
				host ? `http://${host}` : "https://cloudtasks.googleapis.com",
				host !== undefined,
				`/v2/${queue}/tasks`,
				{
					body: JSON.stringify({
						task: {
							// (Asked for twice, it comes once. A name it has had is refused
							// for hours after.)
							name: `${queue}/tasks/${this.code}-${at}${again ? `-${Date.now()}` : ""}`,
							scheduleTime: new Date(at).toISOString(),
							dispatchDeadline: "1800s",
							httpRequest: {
								url: `${this.google.wakeUrl}/wake/${this.code}?at=${at}`,
								httpMethod: "POST",
								oidcToken: {
									serviceAccountEmail: this.google.account,
									audience: this.google.wakeUrl,
								},
							},
						},
					}),
				},
			);
		} catch (error) {
			if (!(error instanceof GoogleError && error.status === 409)) {
				throw error;
			}
		}
	}
}
