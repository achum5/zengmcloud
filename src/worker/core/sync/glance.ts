import { PHASE, PHASE_TEXT } from "../../../common/constants.ts";
import { isSchoolTid } from "../../../common/college.ts";
import type { Game, ScheduleGame } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, lock, local, sim } from "../../util/index.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../../util/orderTeams.ts";
import { getMaxPlayoffSeed } from "../../views/standings.ts";
import { league, season, team } from "../index.ts";
import { getConnectedLid } from "./connect.ts";
import { getLeaguePosition, type LeaguePosition } from "./leaguePosition.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { SyncTransport } from "./types.ts";

// THE LEAGUE AT A GLANCE: a few kilobytes that say how a shared league stands -
// every team's record, place, streak, last games and next games - kept in one
// document OUTSIDE the room, readable by anyone who has its id and writable by
// nobody but a signed-in device.
//
// It exists for things that only ever read: a Home Screen widget, a scoreboard
// on another site. Those can't sign in, can't replay the version chain, and
// must never hold the room code, which can rewrite and delete the league. So
// the id is DERIVED from the code by a slow one-way hash: every device in the
// room can work it out, and the id is no way back to the code.
//
// Written by whichever device just changed what it shows (the one that simmed
// the day, ran the phase, played the playoffs) and once by each device as it
// comes level with the room, so a league whose simmer runs an older build
// still gets one the next time anybody opens it.

export const GLANCE_VERSION = 1;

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
};

export type GlanceTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	colors: [string, string, string];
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
};

const GLANCE_LAST_GAMES = 5;
const GLANCE_NEXT_GAMES = 3;

const isGlanceProGame = (homeTid: number, awayTid: number) =>
	homeTid >= 0 && awayTid >= 0 && !isSchoolTid(homeTid) && !isSchoolTid(awayTid);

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
				list.push(glancePlayedGame(game, i));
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
				return {
					tid: t.tid,
					abbrev: s.abbrev,
					region: s.region,
					name: s.name,
					colors: t.colors,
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

let glanceTransport: SyncTransport | undefined;
let glanceIdPromise: Promise<string> | undefined;
let glanceTimer: ReturnType<typeof setTimeout> | undefined;
let glanceLastBody: string | undefined;
let glanceWriting = false;
let glanceAgain = false;

export const setupGlance = (transport: SyncTransport, code: string) => {
	teardownGlance();
	if (!transport.publishGlance) {
		return;
	}
	glanceTransport = transport;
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
	glanceAgain = false;
};

const writeGlanceNow = async () => {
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
	const body = await buildGlance();
	const bodyJson = JSON.stringify(body);
	if (bodyJson === glanceLastBody || transport !== glanceTransport) {
		return;
	}
	const glance: Glance = { ...body, at: Date.now() };
	const pos = glancePos(await getLeaguePosition());
	const written = await transport.publishGlance(id, {
		pos,
		json: JSON.stringify(glance),
	});
	if (transport === glanceTransport) {
		glanceLastBody = bodyJson;
	}
	syncDebugLog("glance:published", { pos, written, bytes: bodyJson.length });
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
	if (sim.isActive() || lock.get("newPhase") || local.autoPlayUntil) {
		scheduleGlance();
		return;
	}
	glanceWriting = true;
	try {
		await writeGlanceNow();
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
		scheduleGlance();
	}
};

// Something it shows may have changed: write it once things go quiet.
export const scheduleGlance = () => {
	if (!glanceTransport) {
		return;
	}
	if (glanceTimer !== undefined) {
		clearTimeout(glanceTimer);
	}
	glanceTimer = setTimeout(() => void onGlanceTimer(), GLANCE_QUIET_MS);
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
