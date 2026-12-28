import { isSchoolTid } from "../../../common/college.ts";
import { LEAGUE_DATABASE_VERSION } from "../../../common/constants.ts";
import { roomNow } from "../../../common/roomClock.ts";
import {
	gmOf,
	isGm,
	LEVEL_NAMES,
	type OnlinePeople,
	type PartHere,
} from "../../../common/leaguePeople.ts";
import type { GmAlerts } from "../../../common/gmAlerts.ts";
import {
	SEEN_EVERY_MS,
	type MpRoom,
	type OnlineAbout,
	type OnlineCopy,
	type OnlineDiscord,
	type OnlineGms,
	type OnlineSaves,
	type OnlineViewers,
} from "../../../common/onlineLeague.ts";
import { escapeXml } from "../../../common/uniform.ts";
import { league } from "../index.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import {
	g,
	helpers,
	local,
	lock,
	logEvent,
	sim,
	toUI,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { setNobodyWaitsFor } from "./absentGms.ts";
import { setGmsToAlert } from "./gmAlerts.ts";
import { afterAction } from "./afterAction.ts";
import { checkApplyGuard } from "./applyGuard.ts";
import gameAttributesToUI from "../league/gameAttributesToUI.ts";
import { refreshSyncUIState, resolveSyncLocalName } from "./connect.ts";
import { syncDebugLog } from "./debugLog.ts";
import { deviceSaves } from "./deviceSaves.ts";
import { nudgeDraftReady } from "./draftReady.ts";
import { beginEdit } from "./editTurns.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { firebaseConfig, type FirebaseConfig } from "./firebaseConfig.ts";
import { COPY_FORMAT, packLeague } from "./leagueCopy.ts";
import { deviceIdOf } from "./keyHash.ts";
import {
	askServerForDiscord,
	askServerOfPeople,
	inChargeHere,
	isCommissioner,
	keepOwn,
	leagueServer,
	onLeagueServerChange,
	sayHello,
	serverKeys,
	simmedByServer,
} from "./leagueServer.ts";
import { isWatchingLiveBroadcast } from "./liveWatchGate.ts";
import { loadSyncBackend } from "./loadSyncBackend.ts";
import { RESULTS, tryDiscordLink, type DiscordHook } from "./discord.ts";
import { openDiscordForum, setDiscordRoom } from "./discordRoom.ts";
import { keepPartHere, partHere } from "./partHere.ts";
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
// (There can be a great many of them, and nobody waits for one.)
const VIEWER_SEEN_EVERY_MS = 6 * 60 * 60_000;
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
	// When somebody last asked for one, by the room's clock.
	copyWantedAt: number | undefined;
	copying: number | undefined;
	makingCopy: Promise<boolean> | undefined;
	tooFarBehind: boolean;
	discord: RoomDiscord | undefined;
	saves: OnlineSaves | undefined;
	about: string | undefined;
	triedSavingAt: number;
	saidHereAt: number;
	saidHere: string | undefined;
	// (In a league with a server.)
	people: OnlinePeople | undefined;
	peopleSeen: Record<string, number>;
	// (When the Multiplayer page last wanted to know who's here.)
	lookingAt: number;
	viewers: OnlineViewers | undefined;
	deviceId: string | undefined;
	sayingHello: boolean;
	// (Which it has heard, from somebody not on its list yet.)
	heard: string | undefined;
};

let keeping: Keeping | undefined;

const isCurrent = (keep: Keeping) =>
	keeping === keep &&
	g.get("lid") === keep.lid &&
	getSyncEngine() !== undefined;

const hiddenHook = (hook: DiscordHook | undefined) =>
	hook && `https://discord.com/api/webhooks/${hook.id}/…`;

const discordShown = ({ discord }: Keeping): OnlineDiscord | undefined => {
	if (simmedByServer()) {
		// (Its server has the link, and does what there is to do with it.)
		const theirs = leagueServer()?.discord;
		return isCommissioner()
			? { url: theirs?.url, lost: theirs?.lost === true }
			: undefined;
	}
	return (
		discord && {
			url: hiddenHook(discord.forum ?? discord.channel),
			lost: discord.lost,
		}
	);
};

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
		discord: discordShown(keep),
		hasDiscord: simmedByServer()
			? leagueServer()?.discord !== undefined
			: (keep.discord?.forum ?? keep.discord?.channel) !== undefined,
		saves: keep.saves,
		people: keep.people,
		peopleSeen: keep.peopleSeen,
		viewers: keep.viewers,
		deviceId: keep.deviceId,
		pushKey: leagueServer()?.pushKey,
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
			at: roomNow(),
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

const copyDue = (keep: Keeping) => {
	const engine = getSyncEngine();
	// (A league's server makes it itself.)
	if (!engine || leagueServer()) {
		return false;
	}
	if (
		keep.copyWantedAt !== undefined &&
		(keep.copy === undefined ||
			keep.copy.at < keep.copyWantedAt ||
			// (No use to whoever is on this version of the game already.)
			keep.copy.format < COPY_FORMAT ||
			keep.copy.database < LEAGUE_DATABASE_VERSION)
	) {
		return true;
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
			roomNow() - keep.copy.at > COPY_OLD_MS * patience)
	);
};

const renewCopyNow = async (keep: Keeping, room: Room) => {
	try {
		// (Somebody else may have made one since this device last looked.)
		keep.copy = await room.readCopy();
		show(keep);
		if (!copyDue(keep)) {
			return true;
		}
		// (Not taking a turn at it that a device with the whole league could
		// have.)
		return getSyncEngine()?.isCaughtUp() ? await makeCopy(keep, room) : false;
	} catch (error) {
		syncDebugLog("copy:failed", { error: String(error) });
		return false;
	}
};

// (One that is due and can't be made now is made by a later tick.)
const renewCopy = async (keep: Keeping) => {
	if (keep.makingCopy) {
		return await keep.makingCopy;
	}
	const { room } = keep;
	if (!room || !isCurrent(keep) || !copyDue(keep)) {
		return true;
	}
	keep.makingCopy = renewCopyNow(keep, room);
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

const switchHere = async (tid: number) => {
	await league.setGameAttributes({ userTid: tid });
	await updateStatus();
	await updatePlayMenu();
	await toUI("realtimeUpdate", [["firstRun"]]);
};

const sayPart = ({ level, team }: PartHere, before: PartHere) => {
	const say = (text: string) => {
		logEvent({
			type: "info",
			text,
			extraClass: "",
			persistent: true,
			saveToDb: false,
		});
	};
	const nameOf = (tid: number) => {
		const t = g.get("teamInfoCache")[tid];
		return t ? escapeXml(`${t.region} ${t.name}`) : "team";
	};
	const jobOf = (part: PartHere) =>
		isGm(part)
			? `the GM of the ${nameOf(part.team!.tid)}`
			: `an assistant GM of the ${nameOf(part.team!.tid)}`;
	if (JSON.stringify(team) !== JSON.stringify(before.team)) {
		say(
			team
				? `You're now ${jobOf({ team })}.`
				: `You're no longer ${jobOf(before)}.`,
		);
	}
	if (level !== before.level) {
		const named = LEVEL_NAMES[level ?? before.level!].toLowerCase();
		const a = (level ?? before.level) === "commissioner" ? "the" : "a";
		say(
			level ? `You're now ${a} ${named}.` : `You're no longer ${a} ${named}.`,
		);
	}
};

// Who this device's person is, from here on (partHere.ts), and the team it
// shows.
const setPart = async (now: PartHere) => {
	const before = partHere();
	const teamWas = before?.team?.tid;
	if (JSON.stringify(before) !== JSON.stringify(now)) {
		await keepPartHere(now);
	}
	const { said, ...part } = now;
	const { said: heard, ...partBefore } = before ?? {};
	if (!before || JSON.stringify(part) !== JSON.stringify(partBefore)) {
		refreshSyncUIState();
		if (keeping) {
			// (What the room shows them goes by it.)
			show(keeping);
		}
		await gameAttributesToUI({
			godMode: g.get("godMode"),
			spectator: g.getRaw("spectator"),
		} as any);
		await updatePlayMenu();
		if (before) {
			sayPart(part, partBefore);
		}
		await toUI("realtimeUpdate", [["firstRun"]]);
	}
	const tid = now.team?.tid;
	if (
		tid !== undefined &&
		tid !== g.get("userTid") &&
		// (Whoever runs the league may look at another.)
		(!isCommissioner() || (before && tid !== teamWas))
	) {
		await switchHere(tid);
	}
};

// WHO IS WHO, as the league's server has it (common/leaguePeople.ts). It knows
// a device by its uid, till Google gives that another, and by its key, once it
// has been told: somebody new to it by their ID says hello with theirs, and so
// does whoever had a part and isn't on its list.
const keepPart = async (keep: Keeping, room: Room) => {
	const { people } = keep;
	if (!people) {
		return;
	}
	if (!g.get("teamInfoCache")[g.get("userTid")]) {
		// (A rewind to before there was such a team.)
		await switchHere(g.get("userTids")[0] ?? 0);
	}
	const me = people.people.find(({ uids }) => uids.includes(room.uid));
	const before = partHere();
	const name = await resolveSyncLocalName();
	const hello = JSON.stringify([room.uid, name]);
	if (me) {
		const { id, level, team } = me;
		const said = before?.id === id ? before.said : keep.heard;
		await setPart({ id, level, team, said });
		const own = isGm(me) || !team ? me.own : gmOf(people.people, team.tid)?.own;
		if (own) {
			await keepOwn(
				own === me.own ? own : { followSid: own.userSid ?? own.followSid },
			);
		}
		if (said === hello) {
			return;
		}
	} else if (
		before &&
		before.id === undefined &&
		(serverKeys().commissioner === undefined ||
			people.people.some(({ level }) => level === "commissioner"))
	) {
		return;
	}
	if (keep.sayingHello || !leagueServer()) {
		return;
	}
	keep.sayingHello = true;
	try {
		const known = await sayHello(name);
		if (!isCurrent(keep)) {
			return;
		}
		if (known) {
			keep.heard = hello;
			if (me) {
				await setPart({ ...partHere(), said: hello });
			}
		} else if (!me) {
			await setPart({});
		}
	} finally {
		keep.sayingHello = false;
	}
};

// (By whoever's device this is, and once in a long while of the many who only
// watch.)
const sayHereToServer = async (keep: Keeping, room: Room) => {
	const part = partHere();
	if (!part) {
		return;
	}
	const isViewer = part.id === undefined;
	const name = await resolveSyncLocalName();
	const saying = JSON.stringify([name, isViewer]);
	if (
		keep.saidHere !== saying ||
		Date.now() - keep.saidHereAt >=
			(isViewer ? VIEWER_SEEN_EVERY_MS : SEEN_EVERY_MS)
	) {
		keep.saidHere = saying;
		keep.saidHereAt = Date.now();
		await room.sayWhoIsHere(keep.deviceId!, name, isViewer);
	}
};

// This device's team is its GM's, by name, and one the computer keeps its
// hands off.
const keepTeam = async (keep: Keeping, room: Room) => {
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
	const { room, people } = keep;
	if (!room) {
		return;
	}
	if (!simmedByServer()) {
		keep.seen = await room.readSeen();
	} else if (people) {
		[keep.peopleSeen, keep.viewers] = await Promise.all([
			room.readPeopleSeen(people),
			room.readViewers(people),
		]);
	}
	show(keep);
};

// (Another one, just now.)
export const sayNameInRoom = () => {
	if (keeping) {
		void tickSafely(keeping);
	}
};

export const whoIsHere = async () => {
	if (keeping) {
		keeping.lookingAt = Date.now();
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
	if (
		!isCurrent(keep) ||
		!(
			getSyncEngine()?.isTooFarBehind() ||
			(keep.copy && next < keep.copy.since)
		)
	) {
		return;
	}
	keep.tooFarBehind = true;
	syncDebugLog("room-keeper:too-far-behind", {
		next,
		since: keep.copy?.since,
		copy: keep.copy?.version,
	});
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
	if (simmedByServer()) {
		if (!keep.saves) {
			keep.saves = { saves: [], rewinds: [] };
			keep.stops.push(
				room.onSaves((saves) => {
					keep.saves = saves;
					show(keep);
				}),
			);
		}
		await sayHereToServer(keep, room);
		await keepPart(keep, room);
		// (Whoever they turned out to be.)
		await sayHereToServer(keep, room);
		return;
	}
	const tid = g.get("userTid");
	if (
		Date.now() - keep.saidHereAt >= SEEN_EVERY_MS ||
		keep.saidHere !== String(tid)
	) {
		keep.saidHereAt = Date.now();
		keep.saidHere = String(tid);
		await room.sayHere(tid, await resolveSyncLocalName());
		await lookAround(keep);
	}
	await keepTeam(keep, room);
	if (inChargeHere() && engine.isCaughtUp()) {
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

const listenForTooFarBehind = (keep: Keeping) => {
	getSyncEngine()?.whenTooFarBehind(() => {
		void tickSafely(keep);
	});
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
	setNobodyWaitsFor([]);
	setGmsToAlert({});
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
		listenForTooFarBehind(keeping);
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
		copyWantedAt: undefined,
		copying: undefined,
		makingCopy: undefined,
		tooFarBehind: false,
		discord: undefined,
		saves: undefined,
		about: undefined,
		triedSavingAt: 0,
		saidHereAt: 0,
		saidHere: undefined,
		people: undefined,
		peopleSeen: {},
		lookingAt: 0,
		viewers: undefined,
		deviceId: undefined,
		sayingHello: false,
		heard: undefined,
	};
	keeping = keep;
	try {
		const room = await (await loadSyncBackend()).openRoom(code, keep.config);
		if (keeping !== keep) {
			return;
		}
		keep.room = room;
		keep.deviceId = await deviceIdOf(room.uid);
		keep.copy = await room.readCopy();
		show(keep);
		listenForTooFarBehind(keep);
		keep.stops.push(
			onLeagueServerChange(() => {
				show(keep);
			}),
			room.onGms((gms, people) => {
				const before = people ? keep.people : keep.gms;
				const isNew = people
					? String(people.uids) !== String(keep.people?.uids) &&
						Date.now() - keep.lookingAt < SEEN_EVERY_MS
					: before !== undefined;
				keep.gms = gms;
				keep.people = people;
				setGmsToAlert(gms);
				setNobodyWaitsFor(
					(people?.people ?? []).flatMap((person) =>
						person.away && isGm(person) ? person.team!.tid : [],
					),
				);
				nudgeDraftReady();
				show(keep);
				void tickSafely(keep);
				if (isNew) {
					// (By the time a newcomer is in, they have said so.)
					setTimeout(
						() => {
							void lookAround(keep).catch(() => {});
						},
						before ? 10_000 : 0,
					);
				}
			}),
			room.onDiscord((discord) => {
				if (keeping === keep) {
					setDiscord(keep, room, discord);
				}
			}),
			room.onCopyWanted((at) => {
				keep.copyWantedAt = at;
				// (Whoever is in charge first: everybody hears it at once.)
				setTimeout(
					() => {
						void renewCopy(keep);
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
	if (!keep.copy) {
		keep.copyWantedAt ??= roomNow();
	}
	return await renewCopy(keep);
};

export const letGoOfTeam = async (tid: number) => {
	const room = keeping?.room;
	if (!room) {
		throw new Error("Not connected.");
	}
	await room.freeTeam(tid);
	await league.setGameAttributes({
		userTids: g.get("userTids").filter((userTid) => userTid !== tid),
	});
	await toUI("realtimeUpdate", [["gameAttributes"]]);
};

export const takeTeam = async (tid: number) => {
	const room = keeping?.room;
	if (!room) {
		throw new Error("Not connected.");
	}
	if (simmedByServer()) {
		const { id } = partHere() ?? {};
		if (id === undefined) {
			throw new Error("Only a commissioner or mod can do that.");
		}
		await askServerOfPeople("give", { to: { person: id }, team: { tid } });
	} else {
		await room.takeTeam(tid, await resolveSyncLocalName());
	}
	await switchHere(tid);
};

// What this device's GM wants to be told.
export const setGmAlerts = async (alerts: GmAlerts) => {
	const room = keeping?.room;
	if (!room) {
		throw new Error("Not connected.");
	}
	if (simmedByServer()) {
		await askServerOfPeople("alerts", alerts);
	} else {
		await room.putAlerts(
			g.get("userTid"),
			await resolveSyncLocalName(),
			alerts,
		);
	}
};

// The league's news in the friends' own Discord from now on, by a link one of
// them made there. Only one that worked is kept.
export const connectDiscord = async (link: string) => {
	const keep = keeping;
	if (!keep?.room) {
		throw new Error("Not connected.");
	}
	if (simmedByServer()) {
		await askServerForDiscord(link);
		return;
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
	if (simmedByServer()) {
		await askServerForDiscord(null);
		return;
	}
	await keeping?.room?.dropDiscord();
};
