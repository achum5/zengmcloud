import { deleteDB } from "@dumbmatter/idb";
import { LEAGUE_DATABASE_VERSION } from "../../../common/constants.ts";
import type { Conditions, League } from "../../../common/types.ts";
import type { LeagueAtDoor, OnlineCopy } from "../../../common/onlineLeague.ts";
import type { PartHere } from "../../../common/leaguePeople.ts";
import { unwrapGameAttribute } from "../../../common/unwrapGameAttribute.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { getNewLeagueLid } from "../../util/getNewLeagueLid.ts";
import { g, logEvent, toUI } from "../../util/index.ts";
import { askAgain, gotNoAnswer } from "./askAgain.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { FirebaseConfig } from "./firebaseConfig.ts";
import { deviceSaves } from "./deviceSaves.ts";
import { COPY_FORMAT, layLeague, readOwn } from "./leagueCopy.ts";
import { loadSyncBackend } from "./loadSyncBackend.ts";
import { outbox } from "./outbox.ts";
import type { Room } from "./roomDoor.ts";

// GETTING AN ONLINE LEAGUE ONTO THIS DEVICE: from its link, or again, when it
// went on without this device for too long. What comes down is its copy
// (leagueCopy.ts), as a league of its own here; the changes since come the way
// they do for everybody, once it connects.

type Link = { code: string; config?: FirebaseConfig };

const openRoom = async ({ code, config }: Link) =>
	(await loadSyncBackend()).openRoom(code, config);

// (What Firebase says when it gets no answer is for whoever wrote it.)
const overTheLine =
	<Args extends unknown[], T>(get: (...args: Args) => Promise<T>) =>
	async (...args: Args): Promise<T> => {
		try {
			return await get(...args);
		} catch (error) {
			throw gotNoAnswer(error)
				? new Error(
						"Couldn't reach the league. Check your connection and try again.",
						{ cause: error },
					)
				: error;
		}
	};

// Whether this version of the game can take a copy: one made by an older
// version has to be made again, and one by a newer needs the newer game here.
const canTake = (copy: OnlineCopy | undefined) => {
	if (
		copy === undefined ||
		copy.format < COPY_FORMAT ||
		copy.database < LEAGUE_DATABASE_VERSION
	) {
		return "none";
	}
	return copy.format > COPY_FORMAT || copy.database > LEAGUE_DATABASE_VERSION
		? "newer"
		: "yes";
};

const canStartFrom = async (room: Room, copy: OnlineCopy | undefined) => {
	const can = canTake(copy);
	return can === "yes" && !(await room.goesOnFrom(copy!.version))
		? "none"
		: can;
};

// The league behind a link. With nothing to download there yet, whoever is in
// the league is asked for it.
const look = async ({
	ask,
	...link
}: Link & { ask?: boolean }): Promise<
	(LeagueAtDoor & { download: "yes" | "newer" | "none" }) | undefined
> => {
	const room = await openRoom(link);
	const league = await room.look();
	if (!league) {
		return;
	}
	const download = await canStartFrom(room, league.copy);
	if (download === "none" && ask) {
		await room.askForCopy();
	}
	return { ...league, download };
};
export const lookInLeague = overTheLine(look);

// The pieces in order, a few on their way at a time.
const AHEAD = 3;
const download = async function* (
	room: Room,
	copy: OnlineCopy,
	conditions: Conditions,
) {
	const coming: Promise<Uint8Array | undefined>[] = [];
	const ask = (i: number) => {
		const piece = askAgain(() => room.readPiece(copy.generation, i));
		// (Heard when its turn comes.)
		piece.catch(() => {});
		coming.push(piece);
	};
	for (let i = 0; i < Math.min(AHEAD, copy.pieces); i++) {
		ask(i);
	}
	for (let i = 0; i < copy.pieces; i++) {
		const piece = await coming[i];
		if (!piece) {
			throw new Error("Part of the league is missing.");
		}
		if (i + AHEAD < copy.pieces) {
			ask(i + AHEAD);
		}
		yield piece;
		void toUI(
			"updateLocal",
			[{ mpDownloading: (i + 1) / copy.pieces }],
			conditions,
		);
	}
};

// Among this device's leagues, once it's laid down.
const listLeague = async (
	lid: number,
	userTid: number,
	row: Partial<League>,
) => {
	const db = await connectLeague(lid);
	const attributes: Record<string, any> = Object.fromEntries(
		(await db.getAll("gameAttributes")).map(({ key, value }) => [key, value]),
	);
	const t = await db.get("teams", userTid);
	db.close();
	const now = new Date();
	await idb.meta.add("leagues", {
		created: now,
		starred: undefined,
		...row,
		name: row.name ?? "Online league",
		lid,
		tid: userTid,
		phaseText: "",
		teamName: t?.name ?? "",
		teamRegion: t?.region ?? "",
		imgURL: t?.imgURLSmall ?? t?.imgURL,
		heartbeatID: undefined,
		heartbeatTimestamp: undefined,
		difficulty: unwrapGameAttribute(attributes as any, "difficulty"),
		startingSeason: attributes.startingSeason,
		season: attributes.season,
		lastPlayed: now,
	});
};

const layDown = async (
	room: Room,
	{
		code,
		userTid,
		own,
		row,
	}: {
		code: string;
		userTid: number;
		own?: Record<string, unknown[]>;
		row?: Partial<League>;
	},
	conditions: Conditions,
): Promise<number> => {
	const lid = await getNewLeagueLid();
	void toUI("updateLocal", [{ mpDownloading: 0 }], conditions);
	try {
		// (A new copy can take the place of the one coming down: that one, then.)
		for (let tries = 1; ; tries++) {
			const copy = await askAgain(() => room.readCopy());
			if (!copy || (await askAgain(() => canStartFrom(room, copy))) !== "yes") {
				throw new Error("There's nothing to download yet.");
			}
			try {
				await layLeague({
					lid,
					pieces: download(room, copy, conditions),
					version: copy.version,
					room: code,
					userTid,
					own,
				});
				break;
			} catch (error) {
				syncDebugLog("join:download-failed", { tries, error: String(error) });
				await deleteDB(`league${lid}`);
				const now = await askAgain(() => room.readCopy());
				if (tries >= 3 || now?.generation === copy.generation) {
					throw error;
				}
			}
		}

		// (What this device still had to send was made in another copy of it.)
		const unsent = await outbox.clear(code);
		if (unsent > 0) {
			syncDebugLog("join:unsent-dropped", { unsent });
			logEvent(
				{
					type: "error",
					text:
						unsent === 1
							? "The last change you made on this device may not have reached the league."
							: `The last ${unsent} changes you made on this device may not have reached the league.`,
					saveToDb: false,
					persistent: true,
				},
				conditions,
			);
		}

		const about = await room.readAbout();
		await listLeague(lid, userTid, { name: about?.name, ...row });
		return lid;
	} catch (error) {
		await deleteDB(`league${lid}`);
		throw error;
	} finally {
		void toUI("updateLocal", [{ mpDownloading: undefined }], conditions);
	}
};

// Why it can't be this GM's.
const takeTeam = async (
	room: Room,
	{ tid, name }: { tid: number; name: string },
) => {
	try {
		await room.takeTeam(tid, name);
	} catch (error) {
		const { by } = error as { by?: unknown };
		if (typeof by === "string") {
			return `${by} has that team.`;
		}
		throw error;
	}
};

// Its team is taken first, so that nobody downloads a league for a team that
// went to somebody else meanwhile. `again`: the same GM on another device.
const join = async (
	{
		code,
		config,
		tid,
		name,
		again,
	}: Link & {
		tid: number;
		name: string;
		again: boolean;
	},
	conditions: Conditions,
): Promise<{ lid: number } | { why: string }> => {
	const room = await openRoom({ code, config });
	const why = again ? undefined : await takeTeam(room, { tid, name });
	return why === undefined
		? { lid: await layDown(room, { code, userTid: tid }, conditions) }
		: { why };
};
export const joinLeague = overTheLine(join);

// A league with a server of its own is anybody's to watch, under a name of
// theirs: that takes nothing but the download. A password, or the keys of a
// link from before there were roles, makes them more than that (first, so that
// one that doesn't work is told of here).
const joinItsServer = async (
	{
		code,
		config,
		name,
		deviceKey,
		commissionerKey,
		password,
		knownKey,
	}: Link & {
		name: string;
		deviceKey: string;
		password?: string;
		commissionerKey?: string;
		// The device's key came with the link.
		knownKey: boolean;
	},
	conditions: Conditions,
): Promise<{ lid: number; viewer: boolean } | { why: string }> => {
	const room = await openRoom({ code, config });
	const server = await room.server();
	let why: string | undefined;
	if (server && password) {
		const answer = await room.askServer(server.url, deviceKey, "password", {
			password,
			name,
		});
		why = answer.ok ? undefined : answer.why;
	} else if (server && (knownKey || commissionerKey)) {
		await room.askServer(server.url, deviceKey, "hello", {
			name,
			commissioner: commissionerKey,
		});
	}
	const people = await askAgain(() => room.readPeople());
	const me = people?.people.find(({ uids }) => uids.includes(room.uid));
	// (Used already, by this same device: the download after it was cut off.)
	if (why !== undefined && !me) {
		return { why };
	}
	const syncPart: PartHere = me
		? { id: me.id, level: me.level, team: me.team }
		: {};
	// (Somebody without a team starts off looking at the commissioner's.)
	const theirs = people?.people.find(({ level }) => level === "commissioner");
	const userTid =
		(me?.team ?? theirs?.team)?.tid ??
		(await askAgain(() => room.readAbout()))?.teams[0]?.tid ??
		0;
	const lid = await layDown(
		room,
		{ code, userTid, row: { syncServer: true, syncPart } },
		conditions,
	);
	return { lid, viewer: !me };
};
export const joinServerLeague = overTheLine(joinItsServer);

const getAgain = overTheLine(async (link: Link, conditions: Conditions) => {
	await idb.cache.flush();
	const lid = g.get("lid");
	const row = await idb.meta.get("leagues", lid);
	const now = await layDown(
		await openRoom(link),
		{
			code: link.code,
			userTid: g.get("userTid"),
			own: await readOwn(idb.league),
			row,
		},
		conditions,
	);
	await deviceSaves.move(lid, now);
	return now;
});

// The open league, downloaded again as a league of its own, with what this
// device keeps for itself in it. (The old one goes once the new one is here.
// Two tabs that ask get the same one.)
const gettingAgain = new Map<number, Promise<number>>();
export const getLeagueAgain = async (
	link: Link,
	conditions: Conditions,
): Promise<number> => {
	const lid = g.get("lid");
	const getting = gettingAgain.get(lid) ?? getAgain(link, conditions);
	gettingAgain.set(lid, getting);
	try {
		return await getting;
	} catch (error) {
		gettingAgain.delete(lid);
		throw error;
	}
};

const inOrder = async function* (pieces: Uint8Array[]) {
	yield* pieces;
};

// One of the open league's saves on this device, as a league of its own.
export const openDeviceSave = async (id: string): Promise<number> => {
	const found = await deviceSaves.get(id);
	if (!found) {
		throw new Error("That save is gone.");
	}
	const { save, pieces } = found;
	const lid = await getNewLeagueLid();
	const { userTid } = save;
	try {
		await layLeague({ lid, pieces: inOrder(pieces), userTid });
		const from = await idb.meta.get("leagues", save.lid);
		await listLeague(lid, userTid, {
			name: `${save.name} (${save.text})`,
			syncServerBefore: from?.syncCode ?? from?.syncServerBefore,
		});
		return lid;
	} catch (error) {
		await deleteDB(`league${lid}`);
		throw error;
	}
};
