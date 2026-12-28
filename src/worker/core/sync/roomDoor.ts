import { roomNow } from "../../../common/roomClock.ts";
import {
	Bytes,
	collection,
	deleteField,
	doc,
	documentId,
	getFirestore,
	limit,
	onSnapshot,
	orderBy,
	query,
	serverTimestamp,
	Timestamp,
	updateDoc,
	where,
	writeBatch,
	type DocumentData,
} from "firebase/firestore";
import {
	getCountFromServer,
	getDocFromServer,
	getDocsFromServer,
	runTransaction,
} from "./untilReplaced.ts";
import { putDoc } from "./roomWrites.ts";
import { readGmAlerts, type GmAlerts } from "../../../common/gmAlerts.ts";
import type { OnlinePeople } from "../../../common/leaguePeople.ts";
import {
	VIEWER_DAY_MS,
	type LeagueAtDoor,
	type OnlineAbout,
	type OnlineCopy,
	type OnlineGm,
	type OnlineGms,
	type OnlineSaves,
	type OnlineViewers,
} from "../../../common/onlineLeague.ts";
import { serverIn } from "../../../common/leagueServer.ts";
import { ensureAnonymousAuth } from "./auth.ts";
import type { DiscordHook, DiscordRoom } from "./discord.ts";
import { getFirebaseApp } from "./firebaseApp.ts";
import { firebaseConfig, type FirebaseConfig } from "./firebaseConfig.ts";
import { callServer, onAnswer, putOrder, readAnswer } from "./orderDocs.ts";
import { sendToServer } from "./serverOrders.ts";
import { v2DeltaDocId } from "./v2/protocol.ts";

// WHAT A ROOM KEEPS BESIDES THE LEAGUE'S CHANGES: what the league is (name,
// season, teams), who runs which team, and a copy of it to start from
// (leagueCopy.ts). Read from outside, by somebody with only the link, and kept
// up from inside (roomKeeper.ts).
//
// It takes its project by name and leaves the one this device's own session is
// on alone: a link can be looked at with another league open.

const V2_STATE = "v2state";
const AUTHORITY = "authority";
const ABOUT = "about";
const GMS = "gms";
const COPY = "copy";
const COPY_WANTED = "copyWanted";
const COPY_TURN = "copyTurn";
const DISCORD = "discord";
const SAVES = "saves";

const pieceId = (generation: string, i: number) => `copy_${generation}_${i}`;

// (The most Firestore finds by name at once.)
const NAMES_AT_ONCE = 30;
const VIEWERS_NAMED = 30;

// At most this many deleted in one go (500 is Firestore's own limit).
const DELETES_AT_ONCE = 200;

const text = (value: unknown) =>
	typeof value === "string" ? value : undefined;
const number = (value: unknown) =>
	typeof value === "number" ? value : undefined;

const copyOf = (data: DocumentData | undefined): OnlineCopy | undefined => {
	const generation = text(data?.generation);
	const pieces = number(data?.pieces);
	const version = number(data?.version);
	if (
		!data ||
		generation === undefined ||
		pieces === undefined ||
		version === undefined
	) {
		return;
	}
	return {
		generation,
		pieces,
		version,
		bytes: number(data.bytes) ?? 0,
		since: number(data.since) ?? 1,
		format: number(data.format) ?? 0,
		database: number(data.database) ?? 0,
		at: number(data.at) ?? 0,
	};
};

const aboutOf = (data: DocumentData | undefined): OnlineAbout | undefined => {
	const json = text(data?.json);
	if (json === undefined) {
		return;
	}
	try {
		return JSON.parse(json);
	} catch {}
};

const savesOf = (data: DocumentData | undefined): OnlineSaves => {
	try {
		return JSON.parse(data!.json);
	} catch {
		return { saves: [], rewinds: [] };
	}
};

const gmsOf = (data: DocumentData | undefined): OnlineGms => {
	const out: OnlineGms = {};
	for (const [tid, gm] of Object.entries(data?.teams ?? {})) {
		const { name, uid, own, alerts: theirs } = gm as OnlineGm;
		const alerts = readGmAlerts(theirs);
		out[Number(tid)] = {
			name: text(name) ?? "",
			...(text(uid) ? { uid } : {}),
			...(own ? { own } : {}),
			...(alerts ? { alerts } : {}),
		};
	}
	return out;
};

// Who is who, in a league whose server says so.
const peopleOf = (data: DocumentData | undefined): OnlinePeople | undefined =>
	Array.isArray(data?.people)
		? {
				teams: gmsOf(data),
				people: data.people,
				passwords: data.passwords ?? [],
				uids: data.uids ?? [],
			}
		: undefined;

const chunksOf = <T>(all: T[], size: number) =>
	Array.from({ length: Math.ceil(all.length / size) }, (_, i) =>
		all.slice(i * size, (i + 1) * size),
	);

// `lost`: Discord stopped knowing a link.
export type RoomDiscord = DiscordRoom & { lost: boolean };

const hookOf = (data: DocumentData | undefined): DiscordHook | undefined => {
	const id = text(data?.id);
	const token = text(data?.token);
	const thread = text(data?.thread);
	return id && token ? { id, token, ...(thread ? { thread } : {}) } : undefined;
};

// A forum post being made by a device is marked with when its time for that is
// up, till the post's own ID (a number) takes the mark's place.
const MAKING = "until ";
const MAKING_MS = 60_000;

const discordOf = (data: DocumentData | undefined): RoomDiscord => ({
	forum: hookOf(data?.forum),
	channel: hookOf(data?.channel),
	threads: Object.fromEntries(
		Object.entries(data?.threads ?? {}).filter(
			(entry): entry is [string, string] =>
				text(entry[1]) !== undefined && !text(entry[1])!.startsWith(MAKING),
		),
	),
	lost: data?.lost === true,
});

export class TeamTakenError extends Error {
	readonly by: string;

	constructor(by: string) {
		super(`${by} has that team`);
		this.by = by;
	}
}

export type Room = Awaited<ReturnType<typeof openRoom>>;

export const openRoom = async (
	code: string,
	config: FirebaseConfig = firebaseConfig,
) => {
	const uid = await ensureAnonymousAuth(config);
	// (Asked for each time: a session on the same project can have put a new
	// client in the old one's place, FirebaseTransport.hardRestart.)
	const db = () => getFirestore(getFirebaseApp(config));
	const control = (id: string) => doc(db(), "leagues", code, "control", id);
	const read = async (id: string) =>
		(await getDocFromServer(control(id))).data();

	// The league's own, where it has one.
	const server = async () => {
		const authority = await read(AUTHORITY);
		return serverIn(authority?.holderId, authority?.server);
	};

	const deleteAll = async (ids: string[]) => {
		for (let i = 0; i < ids.length; i += DELETES_AT_ONCE) {
			const batch = writeBatch(db());
			for (const id of ids.slice(i, i + DELETES_AT_ONCE)) {
				batch.delete(control(id));
			}
			await batch.commit();
		}
	};

	return {
		uid,
		server,

		// Everything its link shows, or nothing where there is no such league.
		async look(): Promise<LeagueAtDoor | undefined> {
			const [state, about, gms, copy] = await Promise.all(
				[V2_STATE, ABOUT, GMS, COPY].map(read),
			);
			if (state === undefined) {
				return;
			}
			return {
				about: aboutOf(about),
				gms: gmsOf(gms),
				copy: copyOf(copy),
				version: number(state.version) ?? 0,
				uid,
				hasServer: (await server()) !== undefined,
			};
		},

		async readAbout() {
			return aboutOf(await read(ABOUT));
		},
		async writeAbout(about: OnlineAbout) {
			await putDoc(control(ABOUT), {
				holderId: uid,
				json: JSON.stringify(about),
				updatedAt: serverTimestamp(),
			});
		},

		// What its server has saved of the league.
		onSaves(changed: (saves: OnlineSaves) => void) {
			return onSnapshot(
				control(SAVES),
				(snap) => {
					changed(savesOf(snap.data()));
				},
				() => {},
			);
		},

		// A team for this device's GM, or, with nobody, let go of. Two at the
		// same moment: the first has it. A GM has one team.
		async takeTeam(tid: number, name: string) {
			await runTransaction(db(), async (transaction) => {
				const teams = gmsOf((await transaction.get(control(GMS))).data());
				const there = teams[tid];
				if (there?.uid !== undefined && there.uid !== uid) {
					throw new TeamTakenError(there.name);
				}
				for (const [other, gm] of Object.entries(teams)) {
					if (gm.uid === uid && Number(other) !== tid) {
						delete teams[Number(other)];
					}
				}
				// (Under another name they are still who set their alerts.)
				teams[tid] = {
					...(there?.uid === uid && there.alerts
						? { alerts: there.alerts }
						: {}),
					name,
					uid,
				};
				transaction.set(control(GMS), {
					holderId: uid,
					teams,
					updatedAt: serverTimestamp(),
				});
			});
		},
		// By any device of the team's GM.
		async putAlerts(tid: number, name: string, alerts: GmAlerts) {
			await runTransaction(db(), async (transaction) => {
				const teams = gmsOf((await transaction.get(control(GMS))).data());
				teams[tid] = { ...(teams[tid] ?? { name, uid }), alerts };
				transaction.set(control(GMS), {
					holderId: uid,
					teams,
					updatedAt: serverTimestamp(),
				});
			});
		},
		// The league's server, asked who somebody at the door is.
		async askServer(
			url: string,
			key: string,
			name: "hello" | "password",
			param: unknown,
		) {
			return sendToServer({
				send: (id) =>
					putOrder(db(), code, id, { tid: -1, name, param, key, uid }),
				subscribeOrderAnswer: (sent, answered) =>
					onAnswer(db(), code, sent, answered),
				fetchOrderAnswer: (sent) => readAnswer(db(), code, sent),
				wake: (at) => callServer(getFirebaseApp(config), code, at),
				url: () => url,
			});
		},
		async readPeople() {
			return peopleOf(await read(GMS));
		},
		async freeTeam(tid: number) {
			await runTransaction(db(), async (transaction) => {
				const teams = gmsOf((await transaction.get(control(GMS))).data());
				teams[tid] = { name: "" };
				transaction.set(control(GMS), {
					holderId: uid,
					teams,
					updatedAt: serverTimestamp(),
				});
			});
		},
		onGms(changed: (gms: OnlineGms, people: OnlinePeople | undefined) => void) {
			return onSnapshot(
				control(GMS),
				(snap) => {
					changed(gmsOf(snap.data()), peopleOf(snap.data()));
				},
				() => {},
			);
		},

		// Where the league's news goes in Discord.
		onDiscord(changed: (discord: RoomDiscord) => void) {
			return onSnapshot(
				control(DISCORD),
				(snap) => {
					changed(discordOf(snap.data()));
				},
				() => {},
			);
		},
		// (In place of the last one, whose posts a new one has none of.)
		async putDiscord({ forum, channel, threads, lost }: RoomDiscord) {
			await putDoc(control(DISCORD), {
				holderId: uid,
				forum: forum ?? null,
				channel: channel ?? null,
				threads,
				lost,
			});
		},
		async dropDiscord() {
			await putDoc(control(DISCORD), { holderId: uid });
		},
		async loseDiscord(hook: DiscordHook) {
			await runTransaction(db(), async (transaction) => {
				const data = (await transaction.get(control(DISCORD))).data();
				const { forum, channel } = discordOf(data);
				if (forum?.token === hook.token) {
					transaction.update(control(DISCORD), {
						holderId: uid,
						forum: null,
						threads: {},
						lost: true,
					});
				} else if (channel?.token === hook.token) {
					transaction.update(control(DISCORD), {
						holderId: uid,
						channel: null,
						lost: true,
					});
				}
			});
		},
		// The forum post for a place: there, being made, or this device's to make.
		async claimDiscordThread(place: string) {
			return await runTransaction(db(), async (transaction) => {
				const there = text(
					(await transaction.get(control(DISCORD))).data()?.threads?.[place],
				);
				if (there !== undefined && !there.startsWith(MAKING)) {
					return { id: there };
				}
				if (
					there !== undefined &&
					Number(there.slice(MAKING.length)) > roomNow()
				) {
					return "busy" as const;
				}
				transaction.update(control(DISCORD), {
					holderId: uid,
					[`threads.${place}`]: `${MAKING}${roomNow() + MAKING_MS}`,
				});
				return "mine" as const;
			});
		},
		async putDiscordThread(place: string, id: string | undefined) {
			await updateDoc(control(DISCORD), {
				holderId: uid,
				[`threads.${place}`]: id ?? deleteField(),
			});
		},

		// "I'm in the game", and when each team's GM last was.
		async sayHere(tid: number, name: string) {
			await putDoc(
				doc(db(), "leagues", code, "members", uid),
				{ tid, name, seenAt: serverTimestamp() },
				{ merge: true },
			);
		},
		// The same in a league with a server, where whoever gives out its teams
		// finds a newcomer by the ID of their device.
		async sayWhoIsHere(id: string, name: string, isViewer: boolean) {
			await putDoc(
				doc(db(), "leagues", code, "members", uid),
				{
					id,
					name,
					seenAt: isViewer ? deleteField() : serverTimestamp(),
					viewerAt: isViewer ? serverTimestamp() : deleteField(),
				},
				{ merge: true },
			);
		},
		async readPeopleSeen({ people }: OnlinePeople) {
			const whose = new Map(
				people.flatMap(({ id, uids }) => uids.map((uid) => [uid, id])),
			);
			const seen: Record<string, number> = {};
			await Promise.all(
				chunksOf([...whose.keys()], NAMES_AT_ONCE).map(async (uids) => {
					const members = await getDocsFromServer(
						query(
							collection(db(), "leagues", code, "members"),
							where(documentId(), "in", uids),
						),
					);
					for (const member of members.docs) {
						const { seenAt } = member.data();
						const id = whose.get(member.id)!;
						if (seenAt instanceof Timestamp) {
							seen[id] = Math.max(seen[id] ?? 0, seenAt.toMillis());
						}
					}
				}),
			);
			return seen;
		},
		async readViewers({ uids }: OnlinePeople): Promise<OnlineViewers> {
			const viewers = query(
				collection(db(), "leagues", code, "members"),
				where(
					"viewerAt",
					">",
					Timestamp.fromMillis(Date.now() - VIEWER_DAY_MS),
				),
				orderBy("viewerAt", "desc"),
			);
			const latest = await getDocsFromServer(
				query(viewers, limit(VIEWERS_NAMED)),
			);
			// (Somebody made more than that a moment ago.)
			const docs = latest.docs.filter(({ id }) => !uids.includes(id));
			return {
				names: docs.map((member) => text(member.data().name) ?? ""),
				count:
					latest.size < VIEWERS_NAMED
						? docs.length
						: (await getCountFromServer(viewers)).data().count,
			};
		},
		async readSeen() {
			const members = await getDocsFromServer(
				collection(db(), "leagues", code, "members"),
			);
			const seen: Record<number, number> = {};
			for (const member of members.docs) {
				const { tid, seenAt } = member.data();
				if (typeof tid === "number" && seenAt instanceof Timestamp) {
					seen[tid] = Math.max(seen[tid] ?? 0, seenAt.toMillis());
				}
			}
			return seen;
		},

		async readCopy() {
			return copyOf(await read(COPY));
		},
		// Whether a league at that version can go on from there: the changes
		// after it are kept for so long (common/syncRetention.ts), and one that
		// is gone is the first of the ones it needs. (The newest is with the
		// state itself as well, where it is small.)
		async goesOnFrom(version: number) {
			if ((await read(v2DeltaDocId(version + 1, 0))) !== undefined) {
				return true;
			}
			const state = await read(V2_STATE);
			const newest = number(state?.version) ?? 0;
			return (
				newest <= version ||
				(newest === version + 1 && text(state?.delta) !== undefined)
			);
		},
		async readPiece(generation: string, i: number) {
			const data = (await read(pieceId(generation, i)))?.data;
			return data instanceof Bytes ? data.toUint8Array() : undefined;
		},
		async writePiece(generation: string, i: number, piece: Uint8Array) {
			await putDoc(control(pieceId(generation, i)), {
				holderId: uid,
				data: Bytes.fromUint8Array(piece),
			});
		},
		async deletePieces(generation: string, pieces: number) {
			await deleteAll(
				Array.from({ length: pieces }, (_, i) => pieceId(generation, i)),
			);
		},
		// All its pieces there, a copy is the one to take from here on, unless a
		// newer one got there first. What it takes the place of comes back.
		async putCopy(copy: OnlineCopy) {
			return await runTransaction(db(), async (transaction) => {
				const there = copyOf((await transaction.get(control(COPY))).data());
				if (there && there.version > copy.version) {
					return { put: false, before: there };
				}
				transaction.set(control(COPY), { holderId: uid, ...copy });
				return { put: true, before: there };
			});
		},

		// One device at a time makes the copy: a turn at it, unless another
		// device's isn't over yet.
		async takeCopyTurn(forMs: number) {
			return await runTransaction(db(), async (transaction) => {
				const turn = (await transaction.get(control(COPY_TURN))).data();
				if (
					turn &&
					turn.holderId !== uid &&
					(number(turn.until) ?? 0) > roomNow()
				) {
					return false;
				}
				transaction.set(control(COPY_TURN), {
					holderId: uid,
					until: roomNow() + forMs,
				});
				return true;
			});
		},
		async endCopyTurn() {
			await putDoc(control(COPY_TURN), { holderId: uid, until: 0 });
		},

		// Somebody at the door with nothing to download.
		async askForCopy() {
			const its = await server();
			if (its) {
				await callServer(getFirebaseApp(config), code, its.url);
				return;
			}
			await putDoc(control(COPY_WANTED), {
				holderId: uid,
				at: serverTimestamp(),
			});
		},
		onCopyWanted(wanted: (at: number) => void) {
			return onSnapshot(
				control(COPY_WANTED),
				(snap) => {
					const at = snap.data()?.at;
					if (at instanceof Timestamp) {
						wanted(at.toMillis());
					}
				},
				() => {},
			);
		},

		// The league's changes from version `from` up to (not) `to`, gone. Not
		// read first, only counted: reading them would be downloading them.
		async deleteVersions(from: number, to: number) {
			const versions = (a: number, b: number) =>
				query(
					collection(db(), "leagues", code, "control"),
					where("version", ">=", a),
					where("version", "<", b),
				);
			const parts = async (a: number, b: number) =>
				(await getCountFromServer(versions(a, b))).data().count;
			const ids: string[] = [];
			const all = await parts(from, to);
			for (let version = from; version < to; version++) {
				const count = all === to - from ? 1 : await parts(version, version + 1);
				for (let i = 0; i < count; i++) {
					ids.push(v2DeltaDocId(version, i));
				}
			}
			await deleteAll(ids);
		},
	};
};
