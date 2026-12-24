import { isSchoolTid } from "../../../common/college.ts";
import { LEAGUE_DATABASE_VERSION } from "../../../common/constants.ts";
import {
	SEEN_EVERY_MS,
	type MpRoom,
	type OnlineAbout,
	type OnlineCopy,
	type OnlineGms,
	type OnlineSaves,
} from "../../../common/onlineLeague.ts";
import { league } from "../index.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import {
	g,
	helpers,
	local,
	lock,
	sim,
	toUI,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { afterAction } from "./afterAction.ts";
import { checkApplyGuard } from "./applyGuard.ts";
import { resolveSyncLocalName } from "./connect.ts";
import { syncDebugLog } from "./debugLog.ts";
import { deviceSaves } from "./deviceSaves.ts";
import { beginEdit } from "./editTurns.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { firebaseConfig, type FirebaseConfig } from "./firebaseConfig.ts";
import { COPY_FORMAT, packLeague } from "./leagueCopy.ts";
import {
	askServerForTeam,
	askServerToFreeTeam,
	inChargeHere,
	isCommissioner,
	keepOwn,
	leagueServer,
	seatHere,
	simmedByServer,
} from "./leagueServer.ts";
import { isWatchingLiveBroadcast } from "./liveWatchGate.ts";
import { loadSyncBackend } from "./loadSyncBackend.ts";
import { RESULTS, tryDiscordLink, type DiscordHook } from "./discord.ts";
import { openDiscordForum, setDiscordRoom } from "./discordRoom.ts";
import type { Room, RoomDiscord } from "./roomDoor.ts";
import { seasonOver, stageText } from "./stageText.ts";
import { readAppliedVersion } from "./v2/applyVersion.ts";

// KEEPING THE ROOM. While a device is in an online league it also keeps up
// what the room holds besides the league's changes (roomDoor.ts): who runs
// this device's team, what the league is, and a copy of it for whoever opens
// its link. Any device can: there is no server to do it, and nobody's computer
// has to be on for it.
//
// A new copy lets the changes before the last one go, so a league's space
// stays about the size of the league however long it is played. (It is the
// league owner's own free space.)

const TICK_MS = 60_000;
// A new copy once this many changes have come since the last one, or this many
// and it's this old. Phones leave it to a computer for longer.
const COPY_AFTER = 120;
const COPY_AFTER_OLD = 20;
const COPY_OLD_MS = 2 * 86_400_000;
const PHONE_WAITS = 2.5;
const isPhone = () =>
	/android|iphone|ipad|mobile/i.test(globalThis.navigator?.userAgent ?? "");
// Making and sending one takes a slow phone a few minutes; a device that went
// away in the middle of it holds the others up this long.
const COPY_TURN_MS = 10 * 60_000;
const COPY_TRIES = 5;
// A device's own saves of a league that has a server.
const SAVE_EVERY_MS = 86_400_000;
const SAVE_AGAIN_MS = 30 * 60_000;

type Keeping = {
	lid: number;
	code: string;
	// The league's own project, where nothing is anybody else's to tidy up.
	ownProject: boolean;
	config: FirebaseConfig;
	room: Room | undefined;
	timer: ReturnType<typeof setInterval> | undefined;
	stops: (() => void)[];
	gms: OnlineGms | undefined;
	seen: Record<number, number>;
	copy: OnlineCopy | undefined;
	copying: number | undefined;
	makingCopy: Promise<boolean> | undefined;
	tooFarBehind: boolean;
	discord: RoomDiscord | undefined;
	saves: OnlineSaves | undefined;
	about: string | undefined;
	triedSavingAt: number;
	saidName: string | undefined;
	saidHereAt: number;
	saidHereTid: number | undefined;
};

let keeping: Keeping | undefined;

const isCurrent = (keep: Keeping) =>
	keeping === keep &&
	g.get("lid") === keep.lid &&
	getSyncEngine() !== undefined;

const hiddenHook = (hook: DiscordHook | undefined) =>
	hook && `https://discord.com/api/webhooks/${hook.id}/…`;

const show = (keep: Keeping) => {
	if (!isCurrent(keep) || !keep.room) {
		return;
	}
	const mpRoom: MpRoom = {
		code: keep.code,
		uid: keep.room.uid,
		gms: keep.gms ?? {},
		at: Date.now(),
		seen: keep.seen,
		copy: keep.copy,
		copying: keep.copying,
		tooFarBehind: keep.tooFarBehind,
		discord: keep.discord && {
			url: hiddenHook(keep.discord.forum ?? keep.discord.channel),
			lost: keep.discord.lost,
		},
		saves: keep.saves,
	};
	void toUI("updateLocal", [{ mpRoom }]);
};

export const leagueAbout = async (): Promise<OnlineAbout> => {
	const { name } = (await idb.meta.get("leagues", g.get("lid")))!;
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	return {
		name,
		season: g.get("season"),
		phase: g.get("phase"),
		teams: teams.map((t) => {
			// (A logo can be a whole picture written out as its address: too big
			// for everybody's, and the door does without.)
			const imgURL = t.imgURLSmall ?? t.imgURL;
			return {
				tid: t.tid,
				region: t.region,
				name: t.name,
				abbrev: t.abbrev,
				...(imgURL && imgURL.length < 5_000 ? { imgURL } : {}),
			};
		}),
	};
};

// What of the league is still under way or waiting to go up. With nothing, what's
// in the database is a version of it, whole.
const underWay = async () => {
	const engine = getSyncEngine();
	if (!engine) {
		return "disconnected";
	}
	if (!checkApplyGuard()) {
		return "busy";
	}
	if (!engine.isCaughtUp()) {
		return "behind";
	}
	if (engine.inAdvance() || sim.isActive() || lock.get("newPhase")) {
		return "simming";
	}
	if (changeTracker.size() > 0) {
		return "changes";
	}
	if ((await engine.pendingUploadCount()) > 0) {
		return "uploading";
	}
};

// The league packed as it is at one version. (Read over a few seconds: if
// anything of it changed meanwhile, that wasn't any one version, and it's read
// again.)
const packAtOneVersion = async (keep: Keeping) => {
	let why;
	for (let i = 0; i < COPY_TRIES; i++) {
		if (i > 0) {
			await new Promise((resolve) => {
				setTimeout(resolve, 5_000 * i);
			});
		}
		if (!isCurrent(keep)) {
			return;
		}
		why = await underWay();
		if (why) {
			continue;
		}
		await idb.cache.flush();
		const version = await readAppliedVersion();
		const pieces = await packLeague(idb.league);
		why =
			(await underWay()) ??
			((await readAppliedVersion()) === version ? undefined : "moved on");
		if (!why && isCurrent(keep)) {
			return { version, pieces };
		}
	}
	syncDebugLog("copy:not-at-rest", { why });
};

const makeCopy = async (keep: Keeping, room: Room) => {
	if (!(await room.takeCopyTurn(COPY_TURN_MS))) {
		return false;
	}
	const startedAt = Date.now();
	keep.copying = 0;
	show(keep);
	try {
		const packed = await packAtOneVersion(keep);
		if (!packed) {
			return false;
		}
		const { version, pieces } = packed;
		const generation = `${version}_${Date.now().toString(36)}`;
		let bytes = 0;
		for (const [i, piece] of pieces.entries()) {
			if (!isCurrent(keep)) {
				await room.deletePieces(generation, i);
				return false;
			}
			await room.writePiece(generation, i, piece);
			bytes += piece.length;
			keep.copying = (i + 1) / pieces.length;
			show(keep);
		}
		const last = keep.copy ?? (await room.readCopy());
		const copy: OnlineCopy = {
			generation,
			pieces: pieces.length,
			bytes,
			version,
			// A device goes on from the last copy's version by its changes; from
			// further back it takes the new one.
			since: keep.ownProject && last ? last.version + 1 : (last?.since ?? 1),
			format: COPY_FORMAT,
			database: LEAGUE_DATABASE_VERSION,
			at: Date.now(),
		};
		const about = await leagueAbout();
		await room.writeAbout(about);
		keep.about = JSON.stringify(about);
		const { put, before } = await room.putCopy(copy);
		syncDebugLog("copy:made", {
			put,
			version,
			pieces: pieces.length,
			bytes,
			ms: Date.now() - startedAt,
		});
		if (!put) {
			await room.deletePieces(generation, pieces.length);
			return true;
		}
		keep.copy = copy;
		if (before) {
			await room.deletePieces(before.generation, before.pieces);
			if (before.since < copy.since) {
				await room.deleteVersions(before.since, copy.since);
			}
		}
		return true;
	} finally {
		keep.copying = undefined;
		show(keep);
		void room.endCopyTurn().catch(() => {});
	}
};

const copyDue = (keep: Keeping, wantedAt?: number) => {
	const engine = getSyncEngine();
	// (A league's server makes it itself.)
	if (!engine || leagueServer()) {
		return false;
	}
	if (wantedAt !== undefined) {
		return keep.copy === undefined || keep.copy.at < wantedAt;
	}
	// (The game's own project's rooms are made one when somebody asks.)
	if (!keep.ownProject) {
		return false;
	}
	if (!keep.copy) {
		return true;
	}
	const { maxSeq: roomVersion } = engine.getCatchUpDiagnostics();
	const changes = roomVersion - keep.copy.version;
	const patience = isPhone() ? PHONE_WAITS : 1;
	return (
		changes >= COPY_AFTER * patience ||
		(changes >= COPY_AFTER_OLD &&
			Date.now() - keep.copy.at > COPY_OLD_MS * patience)
	);
};

const renewCopyNow = async (keep: Keeping, room: Room, wantedAt?: number) => {
	try {
		// (Somebody else may have made one since this device last looked.)
		keep.copy = await room.readCopy();
		show(keep);
		return copyDue(keep, wantedAt) ? await makeCopy(keep, room) : true;
	} catch (error) {
		syncDebugLog("copy:failed", { error: String(error) });
		return false;
	}
};

const renewCopy = async (keep: Keeping, wantedAt?: number) => {
	if (keep.makingCopy) {
		return await keep.makingCopy;
	}
	const { room } = keep;
	if (!room || !isCurrent(keep) || !copyDue(keep, wantedAt)) {
		return true;
	}
	keep.makingCopy = renewCopyNow(keep, room, wantedAt);
	try {
		return await keep.makingCopy;
	} finally {
		keep.makingCopy = undefined;
	}
};

// A save of the league for this device to keep (deviceSaves.ts), when it has
// none of today or of the season that's over.
const saveHere = async (keep: Keeping) => {
	const now = Date.now();
	if (
		!leagueServer() ||
		!isCurrent(keep) ||
		now - keep.triedSavingAt < SAVE_AGAIN_MS ||
		local.liveSimGid !== undefined ||
		isWatchingLiveBroadcast()
	) {
		return;
	}
	const { lid } = keep;
	const saves = await deviceSaves.of(lid);
	const over = seasonOver();
	const rewoundAt = leagueServer()?.rewound?.at ?? 0;
	const seasonEnds =
		over !== undefined &&
		!saves.some(({ season, at }) => season === over && at > rewoundAt);
	if (!seasonEnds && saves[0] && now - saves[0].at < SAVE_EVERY_MS) {
		return;
	}
	keep.triedSavingAt = now;
	const packed = await packAtOneVersion(keep);
	if (!packed) {
		return;
	}
	await deviceSaves.add(
		{
			lid,
			at: Date.now(),
			text: await stageText(),
			season: seasonEnds ? over : undefined,
			name: (await idb.meta.get("leagues", lid))!.name,
			userTid: g.get("userTid"),
		},
		packed.pieces,
	);
};

export const getDeviceSaves = () => deviceSaves.of(g.get("lid"));

// A league record changed by the keeper itself: sent like an edit of the GM's.
const edit = async (change: () => Promise<void>) => {
	const turn = await beginEdit();
	try {
		await changeTracker.runCaptured(change);
		turn.done();
		await afterAction("main", "updateMultiTeamMode", { onQueued: turn.end });
	} finally {
		turn.end();
	}
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

// The same in a league with a server of its own, which knows its GMs by their
// keys: whatever team is this one's is this device's.
const keepSeat = async (keep: Keeping, room: Room) => {
	if (keep.gms === undefined || !leagueServer()) {
		return;
	}
	const missing = !g.get("teamInfoCache")[g.get("userTid")];
	if (missing) {
		// (A rewind to before there was such a team.)
		await switchHere(g.get("userTids")[0] ?? 0);
	}
	const seat = await seatHere();
	const gms = Object.entries(keep.gms).filter(([, { name }]) => name !== "");
	const name = await resolveSyncLocalName();
	const mine = gms.find(([, gm]) => gm.seat === seat);
	let tid = g.get("userTid");
	if (mine) {
		if (Number(mine[0]) !== tid && !isCommissioner()) {
			await switchHere(Number(mine[0]));
		}
		tid = Number(mine[0]);
		if (mine[1].own) {
			await keepOwn(mine[1].own);
		}
		// (Two devices of one GM may each have a name for them: the last to
		// open the league.)
		if (mine[1].name === name) {
			return;
		}
	} else {
		// (From before it had its keys; or new, and nobody's.)
		const before = gms.find(([, { uid }]) => uid === room.uid);
		if (before) {
			tid = Number(before[0]);
		} else if (keep.gms[tid] || !g.get("userTids").includes(tid)) {
			return;
		}
	}
	if (keep.saidName === name) {
		return;
	}
	keep.saidName = name;
	try {
		await askServerForTeam(tid, name);
	} catch (error) {
		keep.saidName = undefined;
		throw error;
	}
};

// This device's team is its GM's, by name, and one the computer keeps its
// hands off.
const keepTeam = async (keep: Keeping, room: Room) => {
	if (simmedByServer()) {
		return keepSeat(keep, room);
	}
	const tid = g.get("userTid");
	const there = keep.gms?.[tid];
	if (keep.gms === undefined || there?.name === "") {
		// (Not read yet, or let go of: theirs to take again.)
		return;
	}
	const name = await resolveSyncLocalName();
	const mine = there?.uid === room.uid;
	// (One team each: looking in on a league mate's doesn't make it this GM's.)
	const hasTeam = Object.values(keep.gms).some(
		({ name, uid }) => uid === room.uid && name !== "",
	);
	if (
		(there === undefined && !hasTeam && g.get("userTids").includes(tid)) ||
		(mine && there.name !== name)
	) {
		await room.takeTeam(tid, name);
	}
	if (
		mine &&
		!g.get("userTids").includes(tid) &&
		getSyncEngine()?.isCaughtUp()
	) {
		await edit(async () => {
			await league.setGameAttributes({
				userTids: [...g.get("userTids"), tid].sort((a, b) => a - b),
			});
		});
	}
};

// Who has been here and when, as of now.
const lookAround = async (keep: Keeping) => {
	if (keep.room) {
		keep.seen = await keep.room.readSeen();
		show(keep);
	}
};

export const whoIsHere = async () => {
	if (keeping) {
		await lookAround(keeping).catch(() => {});
	}
};

// Away for longer than the league's changes are kept, this device can't follow
// them any more: it takes the league's copy again, on the Multiplayer page.
const seeIfTooFarBehind = async (keep: Keeping, room: Room) => {
	if (keep.tooFarBehind) {
		return;
	}
	if (!getSyncEngine()?.isCaughtUp()) {
		keep.copy = await room.readCopy();
	}
	const next = (await readAppliedVersion()) + 1;
	if (!isCurrent(keep) || !keep.copy || next >= keep.copy.since) {
		return;
	}
	keep.tooFarBehind = true;
	syncDebugLog("room-keeper:too-far-behind", { next, since: keep.copy.since });
	show(keep);
	void toUI("realtimeUpdate", [[], helpers.leagueUrl(["multiplayer"])]);
};

const tick = async (keep: Keeping) => {
	const room = keep.room;
	if (!room || !isCurrent(keep)) {
		return;
	}
	await seeIfTooFarBehind(keep, room);
	if (keep.tooFarBehind) {
		return;
	}
	const engine = getSyncEngine()!;
	const tid = g.get("userTid");
	if (
		Date.now() - keep.saidHereAt >= SEEN_EVERY_MS ||
		keep.saidHereTid !== tid
	) {
		keep.saidHereAt = Date.now();
		keep.saidHereTid = tid;
		await room.sayHere(tid, await resolveSyncLocalName());
		await lookAround(keep);
	}
	if (leagueServer() && !keep.saves) {
		keep.saves = { saves: [], rewinds: [] };
		keep.stops.push(
			room.onSaves((saves) => {
				keep.saves = saves;
				show(keep);
			}),
		);
	}
	await keepTeam(keep, room);
	if (inChargeHere() && !leagueServer() && engine.isCaughtUp()) {
		const about = await leagueAbout();
		const json = JSON.stringify(about);
		keep.about ??= JSON.stringify((await room.readAbout()) ?? null);
		if (json !== keep.about) {
			await room.writeAbout(about);
			keep.about = json;
		}
	}
	await renewCopy(keep);
};

const tickSafely = async (keep: Keeping) => {
	try {
		await tick(keep);
	} catch (error) {
		// (The next one tries again.)
		syncDebugLog("room-keeper:tick-failed", { error: String(error) });
	}
};

const setDiscord = (keep: Keeping, room: Room, discord: RoomDiscord) => {
	keep.discord = discord;
	setDiscordRoom({ lid: keep.lid, room, discord });
	show(keep);
};

export const stopKeepingRoom = () => {
	const keep = keeping;
	if (!keep) {
		return;
	}
	keeping = undefined;
	setDiscordRoom(undefined);
	clearInterval(keep.timer);
	for (const stop of keep.stops) {
		stop();
	}
	void toUI("updateLocal", [{ mpRoom: undefined }]);
};

// After every connect. (Reconnected to the same room: on with it.)
export const keepRoom = async (code: string, config?: FirebaseConfig) => {
	const lid = g.get("lid");
	if (keeping?.lid === lid && keeping.code === code) {
		show(keeping);
		void tickSafely(keeping);
		return;
	}
	stopKeepingRoom();
	const keep: Keeping = {
		lid,
		code,
		ownProject:
			config !== undefined && config.projectId !== firebaseConfig.projectId,
		config: config ?? firebaseConfig,
		room: undefined,
		timer: undefined,
		stops: [],
		gms: undefined,
		seen: {},
		copy: undefined,
		copying: undefined,
		makingCopy: undefined,
		tooFarBehind: false,
		discord: undefined,
		saves: undefined,
		about: undefined,
		triedSavingAt: 0,
		saidName: undefined,
		saidHereAt: 0,
		saidHereTid: undefined,
	};
	keeping = keep;
	try {
		const room = await (await loadSyncBackend()).openRoom(code, keep.config);
		if (keeping !== keep) {
			return;
		}
		keep.room = room;
		keep.copy = await room.readCopy();
		show(keep);
		keep.stops.push(
			room.onGms((gms) => {
				const newcomer = keep.gms !== undefined;
				keep.gms = gms;
				show(keep);
				void tickSafely(keep);
				if (newcomer) {
					// (By the time it's in, it has said so.)
					setTimeout(() => {
						void lookAround(keep).catch(() => {});
					}, 10_000);
				}
			}),
			room.onDiscord((discord) => {
				if (keeping === keep) {
					setDiscord(keep, room, discord);
				}
			}),
			room.onCopyWanted((at) => {
				// (Whoever is in charge first: everybody hears it at once.)
				setTimeout(
					() => {
						void renewCopy(keep, at);
					},
					inChargeHere() ? 0 : 3_000 + Math.random() * 5_000,
				);
			}),
		);
		keep.timer = setInterval(() => {
			if (!isCurrent(keep)) {
				if (g.get("lid") !== keep.lid && keeping === keep) {
					stopKeepingRoom();
				}
				return;
			}
			void tickSafely(keep);
			saveHere(keep).catch((error) => {
				syncDebugLog("room-keeper:save-failed", { error: String(error) });
			});
		}, TICK_MS);
	} catch (error) {
		syncDebugLog("room-keeper:start-failed", { error: String(error) });
		if (keeping === keep) {
			stopKeepingRoom();
		}
	}
};

// For the league's link to be any use there has to be a copy to download. The
// Multiplayer page asks for one where the room has none.
export const readyForLink = async () => {
	const keep = keeping;
	if (!keep?.room) {
		return false;
	}
	return await renewCopy(keep, keep.copy ? undefined : Date.now());
};

export const letGoOfTeam = async (tid: number) => {
	const room = keeping?.room;
	if (!room) {
		throw new Error("Not connected.");
	}
	if (simmedByServer()) {
		return askServerToFreeTeam(tid);
	}
	await room.freeTeam(tid);
	await league.setGameAttributes({
		userTids: g.get("userTids").filter((userTid) => userTid !== tid),
	});
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

const switchHere = async (tid: number) => {
	await league.setGameAttributes({ userTid: tid });
	await updateStatus();
	await updatePlayMenu();
	await toUI("realtimeUpdate", [["firstRun"]]);
};

export const takeTeam = async (tid: number) => {
	const room = keeping?.room;
	if (!room) {
		throw new Error("Not connected.");
	}
	const name = await resolveSyncLocalName();
	await (simmedByServer()
		? askServerForTeam(tid, name)
		: room.takeTeam(tid, name));
	await switchHere(tid);
};

// The league's news in the friends' own Discord from now on, by a link one of
// them made there. Only one that worked is kept.
export const connectDiscord = async (link: string) => {
	const keep = keeping;
	if (!keep?.room) {
		throw new Error("Not connected.");
	}
	const { name } = (await idb.meta.get("leagues", g.get("lid")))!;
	const { hook, results } = await tryDiscordLink(link, name);
	const discord: RoomDiscord = {
		forum: results === undefined ? undefined : hook,
		channel: results === undefined ? hook : undefined,
		threads: results === undefined ? {} : { [RESULTS]: results },
		lost: false,
	};
	await keep.room.putDiscord(discord);
	if (keeping !== keep) {
		return;
	}
	// (Its posts are made now, not once the room has said it back.)
	setDiscord(keep, keep.room, discord);
	if (discord.forum) {
		openDiscordForum(
			(await idb.cache.teams.getAll())
				.filter((t) => !t.disabled && !isSchoolTid(t.tid))
				.map((t) => t.tid),
		);
	}
};

export const disconnectDiscord = async () => {
	await keeping?.room?.dropDiscord();
};
