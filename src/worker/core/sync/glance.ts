import {
	DEFAULT_JERSEY,
	PHASE,
	PHASE_TEXT,
	PLAYER,
} from "../../../common/constants.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { getBestPlayerBoxScore } from "../../../common/getBestPlayerBoxScore.ts";
import {
	glancePictureName,
	type GlancePictureAsk,
	type GlancePictureWhat,
} from "../../../common/glancePictures.ts";
import { nightWaitsFor } from "../../../common/leagueClock.ts";
import { dayWindows, SIM_TIME_PHASES } from "../../../common/simWindows.ts";
import { roomNow } from "../../../common/roomClock.ts";
import type {
	ByConf,
	DraftLotteryResult,
	Game,
	LiveShown,
	Player,
	PlayoffSeries,
	ScheduleGame,
	SyncedAutoPlay,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, lock, local, sim, toUI } from "../../util/index.ts";
import { getTeamInfoBySeason } from "../../util/getTeamInfoBySeason.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { getLiveShown } from "../../util/liveGameShown.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "../../util/orderTeams.ts";
import { getMaxPlayoffSeed } from "../../views/standings.ts";
import { draft, league, player, season, team } from "../index.ts";
import { getDraftLotteryProbs } from "../draft/draftLottery.ts";
import { getNumToPick, NotEnoughTeamsError } from "../draft/genOrder.ts";
import { getClinchedPlayoffsBeforeLive } from "../team/updateClinchedPlayoffs.ts";
import getNumPlayoffTeams from "../season/getNumPlayoffTeams.ts";
import { getContractSummary } from "../contract/index.ts";
import { getAutoPlayPreview } from "./autoPlayDays.ts";
import { getConnectedLid } from "./connect.ts";
import { getLeaguePosition, type LeaguePosition } from "./leaguePosition.ts";
import { syncDebugLog } from "./debugLog.ts";
import { shownPhaseReady } from "./draftReady.ts";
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
// auto play, the best players, the pictures. 3: the whole year, not just its
// games - the room's ready-up, each team's latest series kept past the
// playoffs, last season, its moves and payroll, the draft from the lottery
// on, re-signing, free agency; and a place in the league that moves within a
// phase (the draft's picks, free agency's days) as well as from one to the
// next.
export const GLANCE_VERSION = 3;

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

// A team's series in the playoffs.
export type GlanceSeries = {
	// -1 the play-in, 0 the first round ...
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

// A player as a list of them shows him: the draft board, the free agents,
// the players up for a new deal. Ratings as the league's own pages show them
// (the scouts' read of a prospect).
export type GlanceListPlayer = {
	pid: number;
	name: string;
	pos: string;
	age: number;
	ovr: number;
	pot: number;
	// A deal: what he's asking for, or signed for (thousands a year), and its
	// last season.
	amount?: number;
	exp?: number;
	// Re-signing: whether he'd re-sign at all.
	willing?: boolean;
};

// A move a team made, or one that took a player from it, from its side.
export type GlanceMove = {
	// drafted, signed (a free agent), reSigned, released, got (in a trade),
	// traded (away in one), lost (a player who last played for it, signed
	// by another).
	type:
		| "drafted"
		| "signed"
		| "reSigned"
		| "released"
		| "got"
		| "traded"
		| "lost";
	pid: number;
	name: string;
	// The other team in it: who he was traded to or from, who signed him
	// away, who he last played for.
	other?: number;
	// The deal, where it's one (thousands a year), and its last season.
	amount?: number;
	exp?: number;
	// A draft pick: its round and pick.
	round?: number;
	pick?: number;
	season: number;
	phase?: number;
};

// One pick of the season's draft, made or to come.
export type GlanceDraftPick = {
	round: number;
	// In the round; before the lottery, the place it would have if the
	// lottery left the order as the records set it.
	pick: number;
	// Who has it, and whose it was.
	tid: number;
	originalTid: number;
	// Before the lottery: its chance at the first pick.
	chance?: number;
	// Who it took.
	player?: GlanceListPlayer;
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
	// Its latest series this season, from the playoffs on: the one it's in,
	// or the one that ended its year (`playoffRound` says which round is on).
	series?: GlanceSeries;
	// Last season: its record and how far it got.
	prev?: {
		won: number;
		lost: number;
		tied: number;
		otl: number;
		playoffRoundsWon: number;
	};
	// What it pays its players now, released ones too (thousands).
	payroll: number;
	// Its latest moves, newest first.
	moves: GlanceMove[];
	// Re-signing players: its players whose deals are up, and what each asks.
	expiring?: GlanceListPlayer[];
};

// The room's ready-up: the league waits for every team run by a person to be
// ready before its next step (draftReady.ts).
export type GlanceReady = {
	// The step it waits on, as the game's ready-up names it: "Start regular
	// season", "R1P14", "Next day (27 left)", "Cross the trade deadline".
	step: string;
	// The people's teams, ready and not.
	ready: number[];
	waiting: number[];
	// The draft: a person's team on the clock (its pick is its ready).
	onClock?: number;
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
	// The round of the playoffs on now (in the playoffs).
	playoffRound?: { round: number; name: string };
	// The money rules: the salary cap (thousands) and its kind ("soft",
	// "hard", "none").
	salaryCap: number;
	salaryCapType: string;
	teams: GlanceTeam[];
	// The league days still to come, soonest first.
	days: GlanceDay[];
	// Absent while the room's auto play is off (or unknown).
	autoPlay?: GlanceAutoPlay;
	// While the league waits on the room to ready up.
	ready?: GlanceReady;
	// The season's draft, from the lottery to the end of free agency: every
	// pick in order, made or to come.
	draft?: {
		// Whether the order is set (the lottery drawn), or the records'.
		drawn: boolean;
		picks: GlanceDraftPick[];
	};
	// Free agency: its days left, and the best players still out there.
	freeAgency?: {
		daysLeft: number;
		best: GlanceListPlayer[];
	};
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
	// (A playoff night waiting for its users' own games has no time of its own:
	// it's the last one known of, till it ends.)
	const next =
		on && !nightWaitsFor(roomAutoPlay, roomNow())
			? roomAutoPlay.nextRunAt
			: undefined;
	const rules = (roomAutoPlay?.scheduleRules ?? []).filter(
		(rule) => rule.enabled,
	);
	const windows =
		next !== undefined && rules.length > 0 && SIM_TIME_PHASES.has(preview.phase)
			? dayWindows({
					now: new Date(roomNow()),
					preview,
					rules,
					stops: roomAutoPlay!,
					clock: roomAutoPlay!.clock,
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
		.filter((day) => !day.collegeOnly && !day.held)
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

type GlanceScheduleGame = Pick<
	ScheduleGame,
	"gid" | "homeTid" | "awayTid" | "day" | "date"
> & { site?: unknown };

const glanceUpcomingGame = (
	game: GlanceScheduleGame,
	tid: number,
	phase: number,
): GlanceGame => {
	const home = game.homeTid === tid;
	return {
		gid: game.gid,
		opp: home ? game.awayTid : game.homeTid,
		home: home && !game.site,
		day: game.day,
		...(game.date ? { date: game.date } : {}),
		...(phase === PHASE.PLAYOFFS ? { playoffs: true as const } : {}),
	};
};

export const GLANCE_MOVES = 5;
export const GLANCE_FREE_AGENTS = 5;

// Players as a list of them shows them, in the order given, rated as the
// league's own pages rate them (the draft board, the free agents).
const glanceListPlayers = async (
	players: Player[],
	deal?: (
		p: Player,
	) => Promise<Pick<GlanceListPlayer, "amount" | "exp" | "willing">>,
): Promise<GlanceListPlayer[]> => {
	const formatted = await player.formatAll(players, {
		attrs: ["pid", "name", "age"],
		ratings: ["ovr", "pot", "pos"],
		season: g.get("season"),
		showNoStats: true,
		showRookies: true,
		fuzz: true,
		// (Every league mate reads the glance.)
		sharedWithLeague: true,
	});
	const byPid = new Map(players.map((p) => [p.pid, p]));
	const out: GlanceListPlayer[] = [];
	for (const p of formatted) {
		const row = byPid.get(p.pid)!;
		out.push({
			pid: p.pid,
			name: p.name,
			pos: p.ratings.pos,
			age: p.age,
			ovr: p.ratings.ovr,
			pot: p.ratings.pot,
			...(deal ? await deal(row) : {}),
		});
	}
	return out;
};

// A player's deal as it stands: what a free agent asks, what a signed
// player signed for.
const glanceDeal = (p: Player) => {
	const contract = getContractSummary(p);
	return contract ? { amount: contract.amount, exp: contract.exp } : {};
};

// Each team's series in the playoffs: the latest it played this season (the
// one it's in, or the one that ended its year), and the round on now.
const glanceSeries = async (
	currentSeason: number,
	phase: number,
	playoffsByConf: ByConf,
	numPlayoffRounds: number,
	liveShown: LiveShown | undefined,
) => {
	const byTid = new Map<number, GlanceSeries>();
	if (phase < PHASE.PLAYOFFS) {
		return { byTid };
	}
	const stored = await idb.cache.playoffSeries.get(currentSeason);
	const playoffSeries =
		stored && liveShown ? liveShown.playoffSeries(stored) : stored;
	if (!playoffSeries) {
		return { byTid };
	}
	const numGames = g.get("numGamesPlayoffSeries", currentSeason);
	const add = (
		round: number,
		matchups: PlayoffSeries["series"][number],
		toWin: number,
	) => {
		const roundName = helpers.playoffRoundName(
			round,
			numPlayoffRounds,
			playoffsByConf,
		);
		for (const { home, away } of matchups) {
			if (!away) {
				continue;
			}
			for (const [own, opp] of [
				[home, away],
				[away, home],
			] as const) {
				// (Latest first: a team's later series stands.)
				if (!byTid.has(own.tid)) {
					byTid.set(own.tid, {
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
	};
	// The rounds played so far, latest first, then the play-in (one game a
	// matchup; a team that loses its first can be in a second - the later
	// one stands).
	const current = playoffSeries.currentRound;
	for (
		let round = Math.min(current, playoffSeries.series.length - 1);
		round >= 0;
		round--
	) {
		add(
			round,
			playoffSeries.series[round] ?? [],
			Math.ceil((numGames[round] ?? 1) / 2),
		);
	}
	for (const matchups of [...(playoffSeries.playIns ?? [])].reverse()) {
		add(-1, [...matchups].reverse(), 1);
	}
	return {
		byTid,
		...(phase === PHASE.PLAYOFFS
			? {
					playoffRound: {
						round: current,
						name: helpers.playoffRoundName(
							current,
							numPlayoffRounds,
							playoffsByConf,
						),
					},
				}
			: {}),
	};
};

// Each team's latest moves, newest first, from the league's own news of them
// (the events kept for this season and the one before).
const glanceMoves = async (tids: Set<number>) => {
	const byTid = new Map<number, GlanceMove[]>();
	const wants = (tid: number) =>
		tids.has(tid) && (byTid.get(tid)?.length ?? 0) < GLANCE_MOVES;
	const add = (tid: number, move: GlanceMove) => {
		if (wants(tid)) {
			byTid.set(tid, [...(byTid.get(tid) ?? []), move]);
		}
	};
	const full = () => [...tids].every((tid) => !wants(tid));
	const nameOf = async (pid: number) => {
		const p = await idb.merged.players.get(pid);
		return p ? { p, name: `${p.firstName} ${p.lastName}` } : undefined;
	};

	const events = (await idb.cache.events.getAll())
		.filter((event) => GLANCE_MOVE_TYPES.has(event.type))
		.sort((a, b) => b.eid - a.eid);
	for (const event of events) {
		if (full()) {
			break;
		}
		const phase =
			("phase" in event ? event.phase : undefined) ??
			("revert" in event ? event.revert?.phase : undefined);
		const at = {
			season: event.season,
			...(phase !== undefined ? { phase } : {}),
		};
		// (The college level's moves are its own news.)
		if (
			(event.tids ?? []).some((tid) => isSchoolTid(tid)) ||
			("college" in event && event.college !== undefined)
		) {
			continue;
		}
		if (event.type === "trade") {
			if (!event.teams) {
				continue;
			}
			// (Each side's assets are what it got.)
			for (const i of [0, 1] as const) {
				const own = event.tids[i];
				const other = event.tids[i === 0 ? 1 : 0];
				for (const asset of event.teams[i].assets) {
					if ("pid" in asset) {
						const base = { pid: asset.pid, name: asset.name, ...at };
						add(own, { type: "got", other, ...base });
						add(other, { type: "traded", other: own, ...base });
					}
				}
			}
			continue;
		}
		const pid = event.pids?.[0];
		const tid = event.tids?.[0];
		if (pid === undefined || tid === undefined) {
			continue;
		}
		// (A signing can be another team's loss; nothing else is news to a
		// team whose list is full.)
		if (event.type !== "freeAgent" && !wants(tid)) {
			continue;
		}
		const who = await nameOf(pid);
		if (!who) {
			continue;
		}
		const base = { pid, name: who.name, ...at };
		if (event.type === "draft") {
			add(tid, {
				type: "drafted",
				...base,
				round: who.p.draft.round,
				pick: who.p.draft.pick,
			});
		} else if (event.type === "release") {
			add(tid, { type: "released", ...base });
		} else if (event.type === "reSigned" || event.type === "freeAgent") {
			const deal =
				event.contract !== undefined
					? { amount: event.contract.amount, exp: event.contract.exp }
					: {};
			// The team he last played for, if another: a free agent it let go.
			const lastRow = who.p.stats.findLast(
				(row) =>
					row.season >= event.season - 1 &&
					row.tid >= 0 &&
					!isSchoolTid(row.tid),
			);
			const from =
				event.type === "freeAgent" &&
				lastRow !== undefined &&
				lastRow.tid !== tid
					? lastRow.tid
					: undefined;
			add(tid, {
				type: event.type === "reSigned" ? "reSigned" : "signed",
				...base,
				...(from !== undefined ? { other: from } : {}),
				...deal,
			});
			if (from !== undefined) {
				add(from, { type: "lost", ...base, other: tid, ...deal });
			}
		}
	}
	return byTid;
};

const GLANCE_MOVE_TYPES: ReadonlySet<string> = new Set([
	"draft",
	"freeAgent",
	"reSigned",
	"release",
	"trade",
]);

// The season's draft, from the lottery to the end of free agency, as its own
// pages show it: before the lottery, the order the records set with each
// lottery team's chance at the first pick; after it, every pick in order,
// with who it took.
const glanceDraft = async (phase: number): Promise<Glance["draft"]> => {
	if (phase < PHASE.DRAFT_LOTTERY) {
		return undefined;
	}
	const currentSeason = g.get("season");
	const drafted = (await idb.cache.players.getAll())
		.filter(
			(p) =>
				p.draft.year === currentSeason &&
				p.draft.round >= 1 &&
				p.tid >= PLAYER.FREE_AGENT,
		)
		.sort(
			(a, b) => a.draft.round - b.draft.round || a.draft.pick - b.draft.pick,
		);
	const takenBy = new Map(
		(await glanceListPlayers(drafted)).map((row) => [row.pid, row]),
	);
	const madePicks: GlanceDraftPick[] = drafted.map((p) => ({
		round: p.draft.round,
		pick: p.draft.pick,
		tid: p.draft.tid,
		originalTid: p.draft.originalTid,
		...(takenBy.has(p.pid) ? { player: takenBy.get(p.pid)! } : {}),
	}));
	const toCome = (await draft.getOrder()).map((dp): GlanceDraftPick => ({
		round: dp.round,
		pick: dp.pick,
		tid: dp.tid,
		originalTid: dp.originalTid,
	}));

	const drawn =
		phase > PHASE.DRAFT_LOTTERY ||
		(await idb.merged.draftLotteryResults.get(currentSeason)) !== undefined ||
		toCome.every((dp) => dp.pick > 0);
	if (drawn) {
		const picks = [...madePicks, ...toCome].sort(
			(a, b) => a.round - b.round || a.pick - b.pick,
		);
		return picks.length > 0 ? { drawn: true, picks } : undefined;
	}

	// Before the lottery: the order it starts from, as the Draft Lottery page
	// projects it.
	let projection;
	try {
		projection = await draft.genOrder(true);
	} catch (error) {
		if (error instanceof NotEnoughTeamsError) {
			return undefined;
		}
		throw error;
	}
	const lottery = projection.draftLotteryResult as
		| DraftLotteryResult<boolean>
		| undefined;
	const lotteryRows = lottery?.result ?? [];
	const { numPlayInTeams } = await getNumPlayoffTeams(currentSeason);
	const { probs } = getDraftLotteryProbs(
		lottery,
		lottery?.draftType,
		getNumToPick(lottery?.draftType, lotteryRows.length || 14, numPlayInTeams),
	);
	const picks: GlanceDraftPick[] = lotteryRows.map((row, i) => {
		const chance = probs?.[i]?.[0];
		return {
			round: 1,
			pick: i + 1,
			tid: row.tid,
			originalTid: row.originalTid,
			...(chance !== undefined ? { chance } : {}),
		};
	});
	for (const dp of projection.draftPicks) {
		if (dp.round === 1 && dp.pick <= lotteryRows.length) {
			continue;
		}
		picks.push({
			round: dp.round,
			pick: dp.pick,
			tid: dp.tid,
			originalTid: dp.originalTid,
		});
	}
	picks.sort((a, b) => a.round - b.round || a.pick - b.pick);
	return picks.length > 0 ? { drawn: false, picks } : undefined;
};

// Re-signing players: each team's players whose deals are up and who it's
// still talking to, with what each asks of it and whether he'd stay.
const glanceExpiring = async (phase: number) => {
	const byTid = new Map<number, GlanceListPlayer[]>();
	if (phase !== PHASE.RESIGN_PLAYERS) {
		return byTid;
	}
	const negotiations = (await idb.cache.negotiations.getAll()).filter(
		(negotiation) => negotiation.resigning && !isSchoolTid(negotiation.tid),
	);
	for (const tid of new Set(negotiations.map((n) => n.tid))) {
		const players: Player[] = [];
		for (const negotiation of negotiations) {
			if (negotiation.tid === tid) {
				const p = await idb.cache.players.get(negotiation.pid);
				if (p) {
					players.push(p);
				}
			}
		}
		players.sort((a, b) => b.value - a.value);
		byTid.set(
			tid,
			await glanceListPlayers(players, async (p) => {
				const mood = await player.moodInfo(p, tid);
				const contract = getContractSummary(p);
				return {
					amount: mood.contractAmount,
					...(contract ? { exp: contract.exp } : {}),
					willing: mood.willing,
				};
			}),
		);
	}
	return byTid;
};

// Free agency: its days left, and the best players still out there.
const glanceFreeAgency = async (
	phase: number,
): Promise<Glance["freeAgency"]> => {
	if (phase !== PHASE.FREE_AGENCY) {
		return undefined;
	}
	const best = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT)
	)
		.sort((a, b) => b.value - a.value)
		.slice(0, GLANCE_FREE_AGENTS);
	return {
		daysLeft: g.get("daysLeft"),
		best: await glanceListPlayers(best, async (p) => glanceDeal(p)),
	};
};

// The room's ready-up, as every device's header shows it.
const glanceReady = (phase: number): GlanceReady | undefined => {
	const shown = shownPhaseReady();
	if (!shown || shown.phase !== phase) {
		return undefined;
	}
	const onClock = shown.teams.find((t) => t.onClock)?.tid;
	return {
		step: shown.nextStep.label,
		ready: shown.teams.filter((t) => t.ready).map((t) => t.tid),
		waiting: shown.teams.filter((t) => !t.ready).map((t) => t.tid),
		...(onClock !== undefined ? { onClock } : {}),
	};
};

// The league as it stands, from the same records, order and seeds the
// Standings page shows (pro teams; the college level has its own pages). A
// game still being played live is one still to come, as on every page: it's
// not in anything here till it's over (liveGameGate.ts).
export const buildGlance = async (): Promise<Omit<Glance, "at">> => {
	const currentSeason = g.get("season");
	const gate = await getLiveGate();
	const liveShown = await getLiveShown();
	const phase = gate.phase ?? g.get("phase");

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
		liveShown,
	});
	const marks = await getClinchedPlayoffsBeforeLive(teams, gate.games.values());
	if (marks) {
		for (const [i, t] of teams.entries()) {
			t.seasonAttrs.clinchedPlayoffs = marks[i];
		}
	}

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
			liveShown,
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
	const over = (await idb.cache.games.getAll()).filter(
		(game) => !gate.hidden.has(game.gid),
	);
	const games = over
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

	const { dayCutoff } = gate;
	const schedule = [
		...[...gate.games.values()].map((game): GlanceScheduleGame => ({
			gid: game.gid,
			homeTid: game.teams[0].tid,
			awayTid: game.teams[1].tid,
			day: game.day ?? 0,
			date: game.date,
			site: game.neutralSite,
		})),
		...(await season.getSchedule()).filter(
			({ day }) => dayCutoff === undefined || day <= dayCutoff,
		),
	]
		.filter((game) => isGlanceProGame(game.homeTid, game.awayTid))
		.sort((a, b) => a.day - b.day);
	const nextByTid = new Map<number, GlanceGame[]>();
	for (const game of schedule) {
		for (const tid of [game.homeTid, game.awayTid]) {
			const list = nextByTid.get(tid) ?? [];
			if (list.length < GLANCE_NEXT_GAMES) {
				list.push(glanceUpcomingGame(game, tid, phase));
				nextByTid.set(tid, list);
			}
		}
	}

	// Each team's latest series, and the rest of the year: last season, what
	// it pays, its moves, its players up for a new deal.
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", currentSeason).length;
	const { byTid: seriesByTid, playoffRound } = await glanceSeries(
		currentSeason,
		phase,
		playoffsByConf,
		numPlayoffRounds,
		liveShown,
	);
	const prevByTid = new Map(
		(
			await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
				[currentSeason - 1],
				[currentSeason - 1, "Z"],
			])
		).map((ts) => [ts.tid, ts]),
	);
	const tids = new Set(teams.map((t) => t.tid));
	const movesByTid = await glanceMoves(tids);
	const expiringByTid = await glanceExpiring(phase);
	const payrollByTid = new Map<number, number>();
	for (const tid of tids) {
		payrollByTid.set(tid, await team.getPayroll(tid));
	}

	const date = schedule[0]?.date ?? games[0]?.date;
	const { days, autoPlay } = await glanceDays(getRoomAutoPlay());
	const ready = glanceReady(phase);
	const draftPart = await glanceDraft(phase);
	const freeAgency = await glanceFreeAgency(phase);

	return {
		v: GLANCE_VERSION,
		league: await league.getName(),
		season: currentSeason,
		phase,
		phaseText: PHASE_TEXT[phase],
		day: Math.max(0, ...over.map((game) => game.day ?? 0)),
		...(date ? { date } : {}),
		byConf: playoffsByConf !== false,
		confs: confs.map((conf) => ({ cid: conf.cid, name: conf.name })),
		playoffSeeds: maxPlayoffSeed,
		playoffSeedsNoPlayIn: maxPlayoffSeedNoPlayIn,
		numPlayoffRounds,
		...(playoffRound ? { playoffRound } : {}),
		salaryCap: g.get("salaryCap"),
		salaryCapType: g.get("salaryCapType"),
		teams: teams
			.map((t): GlanceTeam => {
				const place = rankByTid.get(t.tid) ?? { rank: 0, gb: 0 };
				const series = seriesByTid.get(t.tid);
				const prev = prevByTid.get(t.tid);
				const expiring = expiringByTid.get(t.tid);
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
					...(prev
						? {
								prev: {
									won: prev.won,
									lost: prev.lost,
									tied: prev.tied,
									otl: prev.otl,
									playoffRoundsWon: prev.playoffRoundsWon,
								},
							}
						: {}),
					payroll: payrollByTid.get(t.tid) ?? 0,
					moves: movesByTid.get(t.tid) ?? [],
					...(expiring ? { expiring } : {}),
				};
			})
			.sort((a, b) => a.tid - b.tid),
		days,
		...(autoPlay ? { autoPlay } : {}),
		...(ready ? { ready } : {}),
		...(draftPart ? { draft: draftPart } : {}),
		...(freeAgency ? { freeAgency } : {}),
	};
};

// Where a glance sits in the league's life: it never replaces a later one (a
// device that comes level with the room just as the simmer writes the next
// day must not put the day before back). Within a phase it moves with the
// phase's own steps: game days, the draft's picks, free agency's days.
export const glancePos = ({
	season,
	phase,
	step,
}: {
	season: number;
	phase: number;
	step: number;
}) =>
	(season * 100 + (phase + 20)) * 10_000 + Math.min(Math.max(0, step), 9999);

// (Steps count up: picks are taken from the order, free agency's days left
// count down.)
const GLANCE_STEP_BASE = 1000;

// A game day moves on as each of its games is over, too, by the thousandth:
// the device that wrote the day down may be gone by the time its last ones,
// played live, are out.
const finalsOf = async (day: number) => {
	const { hidden } = await getLiveGate();
	const over = (await idb.cache.games.getAll()).filter(
		(game) => game.day === day && !hidden.has(game.gid),
	);
	return Math.min(over.length, 999) / 1000;
};

export const glanceStep = async ({ phase, day }: LeaguePosition) => {
	if (phase === PHASE.DRAFT) {
		return GLANCE_STEP_BASE - (await draft.getOrder()).length;
	}
	if (phase === PHASE.FREE_AGENCY) {
		return GLANCE_STEP_BASE - g.get("daysLeft");
	}
	return day + (await finalsOf(day));
};

export const glancePosNow = async () => {
	const position = await getLeaguePosition();
	return glancePos({ ...position, step: await glanceStep(position) });
};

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
	const pos = await glancePosNow();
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
	// The year between the games: picks, signings, releases, trades, the
	// draft lottery, re-signing.
	"players",
	"draftPicks",
	"draftLotteryResults",
	"negotiations",
	"releasedPlayers",
	"events",
]);
