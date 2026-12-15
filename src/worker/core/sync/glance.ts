import {
	DEFAULT_JERSEY,
	PHASE,
	PHASE_TEXT,
} from "../../../common/constants.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { getBestPlayerBoxScore } from "../../../common/getBestPlayerBoxScore.ts";
import {
	glancePictureName,
	type GlancePictureAsk,
	type GlancePictureWhat,
} from "../../../common/glancePictures.ts";
import { dayWindows, SIM_TIME_PHASES } from "../../../common/simWindows.ts";
import type {
	Game,
	ScheduleGame,
	SyncedAutoPlay,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, lock, local, sim, toUI } from "../../util/index.ts";
import { getTeamInfoBySeason } from "../../util/getTeamInfoBySeason.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../../util/orderTeams.ts";
import { getMaxPlayoffSeed } from "../../views/standings.ts";
import { league, season, team } from "../index.ts";
import { getAutoPlayPreview } from "./autoPlayDays.ts";
import { getConnectedLid } from "./connect.ts";
import { getLeaguePosition, type LeaguePosition } from "./leaguePosition.ts";
import { syncDebugLog } from "./debugLog.ts";
import { getRoomAutoPlay, roomAutoPlayHeard } from "./roomAutoPlayClock.ts";
import type { SyncTransport } from "./types.ts";

// THE LEAGUE AT A GLANCE: a few kilobytes that say how a shared league stands -
// every team's record, place, streak, logo, last games (with each side's best
// player in the latest) and next games, the league's days ahead, and when the
// room's auto play sims each of them - kept in one document OUTSIDE the room,
// readable by anyone who has its id and writable by nobody but a signed-in
// device.
//
// It exists for things that only ever read: a Home Screen widget, a scoreboard
// on another site. Those can't sign in, can't replay the version chain, and
// must never hold the room code, which can rewrite and delete the league. So
// the id is DERIVED from the code by a slow one-way hash: every device in the
// room can work it out, and the id is no way back to the code.
//
// Written by whichever device just changed what it shows (the one that simmed
// the day, ran the phase, played the playoffs). Every other device in the room
// keeps it level too: as it comes level with the room, and after it takes in a
// league mate's change, it writes the glance if the one there is behind - from
// an earlier place in the league, or in an older format. So a simmer on an
// older build (which writes an older glance, or none) never leaves readers
// with less than the newest build in the room can give them.
//
// Its format: what a reader can count on finding in it. Raised whenever a
// part is added that readers use; the doc carries it beside the JSON, and the
// rules (public/firestore.rules) let no write lower it, so an older build's
// glance never takes a newer one's parts away. 2: the days ahead, the room's
// auto play, the best players, the pictures.
export const GLANCE_VERSION = 2;

// The id: PBKDF2 of the room code. Slow on purpose - room codes are short and
// often words, and a fast hash of one could be searched back to it.
const GLANCE_SALT = "bbgm-glance-1";
const GLANCE_ROUNDS = 100_000;

export const glanceIdOf = async (code: string): Promise<string> => {
	const enc = new TextEncoder();
	const key = await crypto.subtle.importKey(
		"raw",
		enc.encode(code),
		"PBKDF2",
		false,
		["deriveBits"],
	);
	const bits = await crypto.subtle.deriveBits(
		{
			name: "PBKDF2",
			hash: "SHA-256",
			salt: enc.encode(GLANCE_SALT),
			iterations: GLANCE_ROUNDS,
		},
		key,
		160,
	);
	return Array.from(new Uint8Array(bits), (b) =>
		b.toString(16).padStart(2, "0"),
	).join("");
};

// One game, from one team's side.
export type GlanceGame = {
	gid: number;
	// The other team (its tid; its names are in `teams`).
	opp: number;
	home: boolean;
	day: number;
	// "YYYY-MM-DD" on a calendar season; absent on numbered days.
	date?: string;
	playoffs?: true;
	// Played games only.
	pts?: number;
	oppPts?: number;
	ot?: number;
	// Its best player, as the box score picks him (getBestPlayerBoxScore) - on
	// a team's latest game only.
	top?: GlancePlayer;
};

export type GlancePlayer = {
	pid: number;
	name: string;
	jerseyNumber?: string;
	// The stats the box score names him for, in its order: [stat, value].
	stats: [string, number][];
	// His photo, where he has one on the web.
	imgURL?: string;
	// A PNG of his face (or photo) beside the glance (glancePictures.ts).
	pic?: string;
};

// One league day still to come.
export type GlanceDay = {
	day: number;
	// "YYYY-MM-DD" on a calendar season.
	date?: string;
	// Games on it (pro teams).
	games: number;
	// When the room's auto play sims it (ms, the writer's projection of the
	// room's schedule), while auto play is counting down.
	sim?: number;
	// The league waits before it until the room readies up.
	stop?: true;
	tradeDeadline?: true;
	allStar?: true;
};

// The room's auto play, while it is switched on.
export type GlanceAutoPlay = {
	// The next sim (ms): the countdown every device in the room shows. Absent
	// while it is paused (nobody in charge of simming, or a stop to ready up
	// for).
	next?: number;
	// The sims the schedule runs after it, soonest first, as far as the days
	// ahead take it (each a day or more, by its rules) - for a reader that
	// counts down past `next` before it reads again.
	then: number[];
};

export type GlanceTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	colors: [string, string, string];
	// Its logo as the league shows it (a full address).
	imgURL?: string;
	imgURLSmall?: string;
	// A PNG of it beside the glance (glancePictures.ts).
	logo?: string;
	cid: number;
	did: number;
	won: number;
	lost: number;
	tied: number;
	otl: number;
	// Place in its conference when the playoffs go by conference, else in the
	// league - the seed it would have today.
	rank: number;
	gb: number;
	// "x", "y", "z", "w", "o" as the standings mark them; absent for none.
	clinched?: string;
	streak: string;
	lastTen: string;
	// -1 missed, 0 lost in the 1st round ... numRounds won the title.
	playoffRoundsWon: number;
	// Newest first.
	last: GlanceGame[];
	// Soonest first.
	next: GlanceGame[];
	// Its series this round of the playoffs, if it's in one.
	series?: {
		round: number;
		roundName: string;
		opp: number;
		seed: number;
		oppSeed: number;
		won: number;
		lost: number;
		// Needed to win it.
		toWin: number;
	};
};

export type Glance = {
	v: typeof GLANCE_VERSION;
	// When it was written (the writer's clock, ms).
	at: number;
	league: string;
	season: number;
	phase: number;
	phaseText: string;
	// The last day with a played game, and the date the league is on (the
	// next night with games, or the last one played) on a calendar season.
	day: number;
	date?: string;
	byConf: boolean;
	confs: { cid: number; name: string }[];
	// Seeds that make the playoffs, and those that go straight in.
	playoffSeeds: number;
	playoffSeedsNoPlayIn: number;
	numPlayoffRounds: number;
	teams: GlanceTeam[];
	// The league days still to come, soonest first.
	days: GlanceDay[];
	// Absent while the room's auto play is off (or unknown).
	autoPlay?: GlanceAutoPlay;
};

export const GLANCE_LAST_GAMES = 5;
export const GLANCE_NEXT_GAMES = 5;
export const GLANCE_DAYS = 10;
// (A sim every few minutes for most of a day.)
const GLANCE_SIMS = 48;

const isGlanceProGame = (homeTid: number, awayTid: number) =>
	homeTid >= 0 &&
	awayTid >= 0 &&
	!isSchoolTid(homeTid) &&
	!isSchoolTid(awayTid);

// A picture's full address, as a reader somewhere else needs it: the game's
// own pictures are on this site; one kept in the league itself (an upload)
// has no address.
const fullURL = (url: string | undefined) => {
	if (url === undefined || url === "") {
		return undefined;
	}
	if (/^https?:\/\//.test(url)) {
		return url;
	}
	// (Nowhere to say it's from outside a page of the site, as in a test.)
	const origin = typeof location === "undefined" ? "" : location.origin;
	if (url.startsWith("/") && /^https?:\/\//.test(origin)) {
		return new URL(url, origin).href;
	}
	return undefined;
};

// A side's best player in a played game.
const glanceTopPlayer = async (
	players: Game["teams"][number]["players"],
): Promise<GlancePlayer | undefined> => {
	const played = players.filter((p: any) => (p.min ?? 0) > 0);
	const best = getBestPlayerBoxScore(played);
	if (!best) {
		return undefined;
	}
	const p = best.p as Game["teams"][number]["players"][number];
	const row = await idb.merged.players.get(p.pid);
	const imgURL = fullURL(row?.imgURL);
	return {
		pid: p.pid,
		name: p.name,
		...(p.jerseyNumber !== undefined ? { jerseyNumber: p.jerseyNumber } : {}),
		stats: best.statTexts.map(
			(stat) => [stat, best.processedStats[stat]] as [string, number],
		),
		...(imgURL ? { imgURL } : {}),
	};
};

// The days ahead, and when the room's auto play sims them: the projection
// every device's calendars show (simWindows.ts), of the schedule the room
// shares.
const glanceDays = async (
	roomAutoPlay: SyncedAutoPlay | undefined,
): Promise<Pick<Glance, "days" | "autoPlay">> => {
	const preview = await getAutoPlayPreview();
	const on = !!roomAutoPlay?.enabled;
	const next = on ? roomAutoPlay.nextRunAt : undefined;
	const rules = (roomAutoPlay?.scheduleRules ?? []).filter(
		(rule) => rule.enabled,
	);
	const windows =
		next !== undefined && rules.length > 0 && SIM_TIME_PHASES.has(preview.phase)
			? dayWindows({
					now: new Date(),
					preview,
					rules,
					stops: roomAutoPlay!,
				})
			: [];
	// (A night only college plays is a sim of its own, but no day of the
	// league's.)
	const simByDay = new Map<number, number>();
	for (const { day, window } of windows) {
		if (!day.collegeOnly) {
			simByDay.set(day.day, window.end);
		}
	}
	const then = [
		...new Set(
			windows
				.map(({ window }) => window.end)
				.filter((at) => next === undefined || at > next),
		),
	]
		.sort((a, b) => a - b)
		.slice(0, GLANCE_SIMS);

	const days = preview.upcomingDays
		.filter((day) => !day.collegeOnly)
		.slice(0, GLANCE_DAYS)
		.map((day): GlanceDay => {
			const sim = simByDay.get(day.day);
			return {
				day: day.day,
				...(day.date !== undefined ? { date: day.date } : {}),
				games: day.numGames,
				...(sim !== undefined ? { sim } : {}),
				...(day.simStop ? { stop: true as const } : {}),
				...(day.tradeDeadline ? { tradeDeadline: true as const } : {}),
				...(day.allStar ? { allStar: true as const } : {}),
			};
		});

	return {
		days,
		...(on
			? { autoPlay: { ...(next !== undefined ? { next } : {}), then } }
			: {}),
	};
};

const glancePlayedGame = (game: Game, i: 0 | 1): GlanceGame => {
	const own = game.teams[i];
	const opp = game.teams[i === 0 ? 1 : 0];
	return {
		gid: game.gid,
		opp: opp.tid,
		// (teams[0] is the home team.)
		home: i === 0 && !game.neutralSite,
		day: game.day ?? 0,
		...(game.date ? { date: game.date } : {}),
		...(game.playoffs ? { playoffs: true as const } : {}),
		pts: own.pts,
		oppPts: opp.pts,
		...(game.overtimes > 0 ? { ot: game.overtimes } : {}),
	};
};

const glanceUpcomingGame = (game: ScheduleGame, tid: number): GlanceGame => {
	const home = game.homeTid === tid;
	return {
		gid: game.gid,
		opp: home ? game.awayTid : game.homeTid,
		home: home && !game.site,
		day: game.day,
		...(game.date ? { date: game.date } : {}),
		...(g.get("phase") === PHASE.PLAYOFFS ? { playoffs: true as const } : {}),
	};
};

// The league as it stands, from the same records, order and seeds the
// Standings page shows (pro teams; the college level has its own pages).
export const buildGlance = async (): Promise<Omit<Glance, "at">> => {
	const currentSeason = g.get("season");
	const phase = g.get("phase");
	const position = await getLeaguePosition();

	const teams = await team.getFormattedAll({
		attrs: ["tid", "colors"],
		seasonAttrs: [
			...ORDER_TEAMS_SEASON_ATTRS,
			"abbrev",
			"region",
			"name",
			"clinchedPlayoffs",
			"lastTen",
			"streak",
			"playoffRoundsWon",
			"imgURL",
			"imgURLSmall",
		],
		stats: ORDER_TEAMS_STATS,
		season: currentSeason,
		showNoStats: true,
	});

	const playoffsByConf = await season.getPlayoffsByConf(currentSeason);
	const { maxPlayoffSeed, maxPlayoffSeedNoPlayIn } = await getMaxPlayoffSeed(
		currentSeason,
		playoffsByConf,
	);
	const usePts = g.get("pointsFormula", currentSeason) !== "";
	const confs = g.get("confs", currentSeason);

	// Places and games back, by conference or across the league as the
	// playoffs are seeded.
	const groups =
		playoffsByConf === false
			? [teams]
			: confs.map((conf) =>
					teams.filter((t) => t.seasonAttrs.cid === conf.cid),
				);
	const rankByTid = new Map<number, { rank: number; gb: number }>();
	for (const group of groups) {
		const ordered = await orderTeams(group, teams, {
			season: currentSeason,
		});
		const gb = helpers.gbFromBest(ordered.map((t) => t.seasonAttrs));
		for (const [i, t] of ordered.entries()) {
			rankByTid.set(t.tid, {
				rank: i + 1,
				gb: usePts ? 0 : gb(t.seasonAttrs),
			});
		}
	}

	// The season's played games, newest first.
	const games = (await idb.cache.games.getAll())
		.filter(
			(game) =>
				game.season === currentSeason &&
				isGlanceProGame(game.teams[0].tid, game.teams[1].tid),
		)
		.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid);
	const lastByTid = new Map<number, GlanceGame[]>();
	for (const game of games) {
		for (const i of [0, 1] as const) {
			const tid = game.teams[i].tid;
			const list = lastByTid.get(tid) ?? [];
			if (list.length < GLANCE_LAST_GAMES) {
				const played = glancePlayedGame(game, i);
				if (list.length === 0) {
					const top = await glanceTopPlayer(game.teams[i].players);
					if (top) {
						played.top = top;
					}
				}
				list.push(played);
				lastByTid.set(tid, list);
			}
		}
	}

	const schedule = (await season.getSchedule()).filter((game) =>
		isGlanceProGame(game.homeTid, game.awayTid),
	);
	const nextByTid = new Map<number, GlanceGame[]>();
	for (const game of schedule) {
		for (const tid of [game.homeTid, game.awayTid]) {
			const list = nextByTid.get(tid) ?? [];
			if (list.length < GLANCE_NEXT_GAMES) {
				list.push(glanceUpcomingGame(game, tid));
				nextByTid.set(tid, list);
			}
		}
	}

	// Each team's series this round.
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", currentSeason).length;
	const seriesByTid = new Map<number, GlanceTeam["series"]>();
	if (phase === PHASE.PLAYOFFS) {
		const playoffSeries = await idb.cache.playoffSeries.get(currentSeason);
		const round = playoffSeries?.currentRound ?? -1;
		// (The play-in: one game a matchup, and a team that loses its first
		// can be in a second - the later one is where it stands.)
		const matchups =
			round === -1
				? (playoffSeries?.playIns ?? []).flat()
				: (playoffSeries?.series[round] ?? []);
		const toWin =
			round === -1
				? 1
				: Math.ceil(
						(g.get("numGamesPlayoffSeries", currentSeason)[round] ?? 1) / 2,
					);
		const roundName = helpers.playoffRoundName(
			round,
			numPlayoffRounds,
			playoffsByConf,
		);
		for (const matchup of matchups) {
			const { home, away } = matchup;
			if (!away) {
				continue;
			}
			for (const [own, opp] of [
				[home, away],
				[away, home],
			] as const) {
				seriesByTid.set(own.tid, {
					round,
					roundName,
					opp: opp.tid,
					seed: own.seed,
					oppSeed: opp.seed,
					won: own.won,
					lost: opp.won,
					toWin,
				});
			}
		}
	}

	const date = schedule[0]?.date ?? games[0]?.date;
	const { days, autoPlay } = await glanceDays(getRoomAutoPlay());

	return {
		v: GLANCE_VERSION,
		league: await league.getName(),
		season: currentSeason,
		phase,
		phaseText: PHASE_TEXT[phase],
		day: position.day,
		...(date ? { date } : {}),
		byConf: playoffsByConf !== false,
		confs: confs.map((conf) => ({ cid: conf.cid, name: conf.name })),
		playoffSeeds: maxPlayoffSeed,
		playoffSeedsNoPlayIn: maxPlayoffSeedNoPlayIn,
		numPlayoffRounds,
		teams: teams
			.map((t) => {
				const place = rankByTid.get(t.tid) ?? { rank: 0, gb: 0 };
				const series = seriesByTid.get(t.tid);
				const s = t.seasonAttrs;
				const imgURL = fullURL(s.imgURL);
				const imgURLSmall = fullURL(s.imgURLSmall);
				return {
					tid: t.tid,
					abbrev: s.abbrev,
					region: s.region,
					name: s.name,
					colors: t.colors,
					...(imgURL ? { imgURL } : {}),
					...(imgURLSmall ? { imgURLSmall } : {}),
					cid: s.cid,
					did: s.did,
					won: s.won,
					lost: s.lost,
					tied: s.tied,
					otl: s.otl,
					rank: place.rank,
					gb: place.gb,
					...(s.clinchedPlayoffs ? { clinched: s.clinchedPlayoffs } : {}),
					streak: s.streak,
					lastTen: s.lastTen,
					playoffRoundsWon: s.playoffRoundsWon,
					last: lastByTid.get(t.tid) ?? [],
					next: nextByTid.get(t.tid) ?? [],
					...(series ? { series } : {}),
				};
			})
			.sort((a, b) => a.tid - b.tid),
		days,
		...(autoPlay ? { autoPlay } : {}),
	};
};

// Where a glance sits in the league's life: it never replaces a later one (a
// device that comes level with the room just as the simmer writes the next
// day must not put the day before back).
export const glancePos = ({ season, phase, day }: LeaguePosition) =>
	(season * 100 + (phase + 20)) * 10_000 + day;

// ---------------------------------------------------------------------------
// Publishing.

// Quiet time after the last change before writing: a run of days simmed one
// after another writes once.
const GLANCE_QUIET_MS = 4000;
// How long a device that only keeps the glance level waits after a league
// mate's change.
const GLANCE_LEVEL_MS = 20_000;
// How long a device just in the room waits to hear the room's auto play
// before writing without it: a glance written before then would say auto
// play is off, and stop every reader's countdown until the next sim.
const GLANCE_AUTO_PLAY_WAIT_MS = 30_000;

let glanceTransport: SyncTransport | undefined;
let glanceIdPromise: Promise<string> | undefined;
let glanceTimer: ReturnType<typeof setTimeout> | undefined;
// What the write that's waiting is for: "mine" - this device changed what the
// glance shows, so it's written even over one at the same place; "level" -
// only kept level (see the top), so it's written only where the one there is
// behind.
let glancePending: "mine" | "level" | undefined;
let glanceLastBody: string | undefined;
let glanceWriting = false;
let glanceAgain = false;
let glanceSetUpAt = 0;
// The glance's pictures known to be beside it, and those no page could draw
// (not asked for again this visit).
let glancePicturesThere = new Set<string>();
let glancePicturesFailed = new Set<string>();

export const setupGlance = (transport: SyncTransport, code: string) => {
	teardownGlance();
	if (!transport.publishGlance) {
		return;
	}
	glanceTransport = transport;
	glanceSetUpAt = Date.now();
	glanceIdPromise = glanceIdOf(code);
	// (Swallowed here; a write awaits it again and gives up quietly.)
	glanceIdPromise.catch(() => {});
};

export const teardownGlance = () => {
	if (glanceTimer !== undefined) {
		clearTimeout(glanceTimer);
		glanceTimer = undefined;
	}
	glanceTransport = undefined;
	glanceIdPromise = undefined;
	glanceLastBody = undefined;
	glancePending = undefined;
	glanceAgain = false;
	glancePicturesThere = new Set();
	glancePicturesFailed = new Set();
};

// Each picture the glance names - every team's logo, the face (or photo) of
// each team's best player in its latest game - and where its address goes.
const glancePictureAsks = async (body: Omit<Glance, "at">) => {
	const out: { ask: GlancePictureAsk; put: (url: string) => void }[] = [];
	for (const t of body.teams) {
		if (t.imgURL !== undefined) {
			const what = { kind: "logo" as const, url: t.imgURL };
			out.push({
				ask: { ...what, name: await glancePictureName(what) },
				put: (url) => {
					t.logo = url;
				},
			});
		}
		const top = t.last[0]?.top;
		if (!top) {
			continue;
		}
		let what: GlancePictureWhat | undefined;
		if (top.imgURL !== undefined) {
			what = { kind: "photo", url: top.imgURL };
		} else {
			const p = await idb.merged.players.get(top.pid);
			if (p?.face) {
				// (In the look his team wears this season, as MyFace draws him.)
				const look = await getTeamInfoBySeason(t.tid, body.season);
				what = {
					kind: "face",
					face: p.face,
					colors: look?.colors ?? t.colors,
					jersey: look?.jersey ?? DEFAULT_JERSEY,
					tid: t.tid,
					season: body.season,
				};
			}
		}
		if (what) {
			out.push({
				ask: { ...what, name: await glancePictureName(what) },
				put: (url) => {
					top.pic = url;
				},
			});
		}
	}
	return out;
};

// The glance's pictures put up beside it where they aren't yet (drawn by a
// page of the game), and their addresses put in it. Never in the way of the
// glance itself: a picture that can't be had is left out.
const addGlancePictures = async (
	transport: SyncTransport,
	id: string,
	body: Omit<Glance, "at">,
) => {
	if (
		!transport.glancePictureURL ||
		!transport.hasGlancePicture ||
		!transport.publishGlancePicture
	) {
		return;
	}
	const asks = await glancePictureAsks(body);
	const unknown = [
		...new Map(
			asks
				.map(({ ask }) => ask)
				.filter(
					(ask) =>
						!glancePicturesThere.has(ask.name) &&
						!glancePicturesFailed.has(ask.name),
				)
				.map((ask) => [ask.name, ask]),
		).values(),
	];
	// (Put up already, by this device on an earlier visit or by another.)
	const missing: GlancePictureAsk[] = [];
	await Promise.all(
		unknown.map(async (ask) => {
			if (await transport.hasGlancePicture!(id, ask.name)) {
				glancePicturesThere.add(ask.name);
			} else {
				missing.push(ask);
			}
		}),
	);
	if (missing.length > 0) {
		const drawn = (await toUI("drawGlancePictures", [missing])) ?? [];
		for (const { name, png } of drawn) {
			await transport.publishGlancePicture(id, name, png);
			glancePicturesThere.add(name);
		}
		for (const ask of missing) {
			if (!glancePicturesThere.has(ask.name)) {
				glancePicturesFailed.add(ask.name);
			}
		}
		syncDebugLog("glance:pictures", {
			asked: missing.length,
			drawn: drawn.length,
		});
	}
	for (const { ask, put } of asks) {
		if (glancePicturesThere.has(ask.name)) {
			const url = transport.glancePictureURL(id, ask.name);
			if (url !== undefined) {
				put(url);
			}
		}
	}
};

const writeGlanceNow = async (level: boolean) => {
	const transport = glanceTransport;
	const id = await glanceIdPromise;
	if (!transport?.publishGlance || id === undefined) {
		return;
	}
	// (Only the league this room is about.)
	const connectedLid = getConnectedLid();
	if (connectedLid === undefined || g.get("lid") !== connectedLid) {
		return;
	}
	const pos = glancePos(await getLeaguePosition());
	if (level) {
		// Most of the time whoever changed it has written it already: then
		// there's nothing to make.
		const there = await transport.glanceThere?.(id);
		if (
			there !== undefined &&
			(there.v > GLANCE_VERSION ||
				(there.v === GLANCE_VERSION && there.pos >= pos))
		) {
			return;
		}
	}
	const body = await buildGlance();
	try {
		await addGlancePictures(transport, id, body);
	} catch (error) {
		syncDebugLog("glance:pictures-failed", {
			error: error instanceof Error ? error.message : String(error),
		});
	}
	const bodyJson = JSON.stringify(body);
	if (bodyJson === glanceLastBody || transport !== glanceTransport) {
		return;
	}
	const glance: Glance = { ...body, at: Date.now() };
	const written = await transport.publishGlance(
		id,
		{ v: GLANCE_VERSION, pos, json: JSON.stringify(glance) },
		level,
	);
	if (transport === glanceTransport) {
		glanceLastBody = bodyJson;
	}
	syncDebugLog("glance:published", {
		pos,
		level,
		written,
		bytes: bodyJson.length,
	});
};

const onGlanceTimer = async () => {
	glanceTimer = undefined;
	if (!glanceTransport) {
		return;
	}
	if (glanceWriting) {
		glanceAgain = true;
		return;
	}
	// Not in the middle of a sim or a phase change: what it reads is still
	// moving. Look again in a moment (their own drain asks too).
	if (
		sim.isActive() ||
		lock.get("newPhase") ||
		local.autoPlayUntil ||
		(!roomAutoPlayHeard() &&
			Date.now() - glanceSetUpAt < GLANCE_AUTO_PLAY_WAIT_MS)
	) {
		scheduleGlance(glancePending);
		return;
	}
	const level = glancePending === "level";
	glancePending = undefined;
	glanceWriting = true;
	try {
		await writeGlanceNow(level);
	} catch (error) {
		// Never anything the game waits on or shows: the next change tries
		// again.
		syncDebugLog("glance:failed", {
			error: error instanceof Error ? error.message : String(error),
		});
	} finally {
		glanceWriting = false;
	}
	if (glanceAgain) {
		glanceAgain = false;
		scheduleGlance(glancePending);
	}
};

// Something it shows may have changed: write it once things go quiet. "mine":
// this device changed it; "level": a league mate did, and the device only
// keeps the glance level (see the top), a while later, by when the league
// mate's own write has usually landed.
export const scheduleGlance = (why: "mine" | "level" = "mine") => {
	if (!glanceTransport) {
		return;
	}
	glancePending = glancePending === "mine" || why === "mine" ? "mine" : "level";
	if (glanceTimer !== undefined) {
		clearTimeout(glanceTimer);
	}
	glanceTimer = setTimeout(
		() => void onGlanceTimer(),
		glancePending === "mine" ? GLANCE_QUIET_MS : GLANCE_LEVEL_MS,
	);
	const nodeTimeout = glanceTimer as unknown as
		| { unref?: () => void }
		| undefined;
	if (typeof nodeTimeout?.unref === "function") {
		nodeTimeout.unref();
	}
};

// The stores a glance is made from: a change to any of them is worth a new
// one.
export const GLANCE_STORES: ReadonlySet<string> = new Set([
	"games",
	"schedule",
	"teamSeasons",
	"teams",
	"playoffSeries",
	"gameAttributes",
]);
