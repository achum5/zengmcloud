import { idb } from "../db/index.ts";
import { gamecastInfo, putCollegeLine } from "./liveGameInfo.ts";
import { nationalBroadcastOf, nationalTag } from "./nationalBroadcast.ts";
import { feedAbout } from "../util/socialFeed.ts";
import { g, helpers } from "../util/index.ts";
import type {
	AllStars,
	CourtStyle,
	Game,
	JerseySkinIds,
	TeamSeason,
} from "../../common/types.ts";
import type { TeamGear } from "../../common/playerGear.ts";
import {
	defineView,
	keepType,
	type ViewArgs,
	type ViewInput,
} from "../util/defineView.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { DEFAULT_TEAM_COLORS, PHASE } from "../../common/constants.ts";
import { getProcessedGames } from "../util/getProcessedGames.ts";
import { getAutoRecapForGid } from "../util/getDayGamesForRecap.ts";
import { getBoxScoreFlow } from "../util/gameTimeline.ts";
import { lineupPictures } from "../util/lineupPictures.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import {
	ALL_STAR_GAME_ABBREV,
	ALL_STAR_GAME_TIDS,
	isAllStarTid,
} from "../../common/specialGames.ts";
import { isCollegeGid, isSchoolTid, schoolTid } from "../../common/college.ts";
import { gameRank } from "../core/collegeLevel/ranks.ts";
import { addTourney } from "../core/collegeLevel/tourneyGames.ts";
import { getTeamInfoBySeason } from "../util/getTeamInfoBySeason.ts";

// A COLLEGE GAME is a pro game in the games store (school tids): everything
// below runs on it as on a pro game.
const getGame = (gid: number): Promise<Game | undefined> =>
	idb.merged.games.get(gid);

// Its two schools' games that season (its recap's and its banner's season).
const schoolsGames = async (game: Game) => {
	const games = new Map<number, Game>();
	for (const t of game.teams) {
		for (const gm of await idb.merged.games.getAll({
			schoolTid: t.tid,
			season: game.season,
		})) {
			games.set(gm.gid, gm);
		}
	}
	return [...games.values()].sort((a, b) => a.gid - b.gid);
};

const processInputs = (params: RouteParams<"gameLog">) => {
	const team = validateTeam(params.team, ["special"], g.get("collegeLevel"));

	// For the All-Star Game, the tid of the first All-Star team is used to load the All-Star games
	const tid = team === "special" ? ALL_STAR_GAME_TIDS[0] : team;

	return {
		gid: params.gid !== undefined ? Number.parseInt(params.gid) : -1,
		season: validateSeason(params.season),
		team,
		tid,
	};
};

export type TeamSeasonOverride = {
	region?: string;
	name?: string;
	abbrev?: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: [string, string, string];
	// The basketball court to draw this side on. Present because the games that
	// need an override are exactly the games whose `tid` is an array index
	// rather than a team, so the court cannot be looked up - see
	// boxScoreToLiveSim.
	court?: CourtStyle;
	// And its 3D uniforms (each a picture, or its link) and Team Gear.
	jerseySkins?: JerseySkinIds;
	gear?: TeamGear;
};

// A team's row for a season. The cache only holds the last few seasons, so a
// game from further back - a box score or replay years later - reads its row
// from the database. Missing that, it fell through to today's team: today's
// name, logo and colors on a game from long ago.
const teamSeasonThen = async (tid: number, season: number) => {
	const cached = await idb.cache.teamSeasons.indexGet(
		"teamSeasonsByTidSeason",
		[tid, season],
	);
	if (cached || tid < 0) {
		return cached;
	}
	try {
		return await idb.league
			.transaction("teamSeasons")
			.store.index("season, tid")
			.get([season, tid]);
	} catch {
		return undefined;
	}
};

type TeamSeasonUsed = TeamSeasonOverride &
	Partial<Pick<TeamSeason, "jersey" | "realLooks">>;

// Returns the season row (or override) the team's info came from, if any.
export const setTeamInfo = async (
	t: any,
	i: number,
	allStars: AllStars | undefined,
	game: any,
	teamSeasonOverride?: TeamSeasonOverride,
): Promise<TeamSeasonUsed | undefined> => {
	let used: TeamSeasonUsed | undefined;
	if (isSchoolTid(t.tid)) {
		// A school (a college game).
		const info = await getTeamInfoBySeason(t.tid, game.season);
		t.region = info?.region ?? "";
		t.name = info?.name ?? "";
		t.abbrev = info?.abbrev ?? "";
		t.imgURL = info?.imgURL ?? "";
		t.imgURLSmall = info?.imgURLSmall;
		t.colors = info?.colors;
		// Its Top 25 rank going in.
		t.rank = gameRank(game, i);
	} else if (allStars) {
		const ind = t.tid === ALL_STAR_GAME_TIDS[0] ? 0 : 1;

		if (allStars.type === "byConf" || allStars.type === "top") {
			t.region = "";
			t.name = allStars.teamNames[ind];
		} else {
			// Covers type==="draft" and undefined type, from when draft was the only option
			t.region = "Team";
			t.name = allStars.teamNames[ind].replace("Team ", "");
		}

		if (allStars.type === "top") {
			t.abbrev = `AS${i === 0 ? 2 : 1}`;
		} else {
			t.abbrev = t.name.slice(0, 3).toUpperCase();
			if (i === 1 && t.abbrev === game.teams[0].abbrev) {
				t.abbrev = `${t.abbrev.slice(0, 2)}2`;
			}
		}

		t.imgURL = "";

		for (const p of t.players) {
			const entry = allStars.teams[ind].find((p2) => p2.pid === p.pid);
			p.abbrev = entry ? helpers.getAbbrev(entry.tid) : "";
			p.tid = entry ? entry.tid : g.get("userTid");
		}
	} else {
		const teamSeason =
			teamSeasonOverride ?? (await teamSeasonThen(t.tid, game.season));
		used = teamSeason;
		if (teamSeason) {
			t.region =
				teamSeason.region ??
				(Object.hasOwn(g, "teamInfoCache")
					? g.get("teamInfoCache")[t.tid]?.region
					: "");
			t.name =
				teamSeason.name ??
				(Object.hasOwn(g, "teamInfoCache")
					? g.get("teamInfoCache")[t.tid]?.name
					: "");
			t.abbrev =
				teamSeason.abbrev ??
				(Object.hasOwn(g, "teamInfoCache")
					? g.get("teamInfoCache")[t.tid]?.abbrev
					: "");
			t.imgURL =
				teamSeason.imgURL ??
				(Object.hasOwn(g, "teamInfoCache")
					? g.get("teamInfoCache")[t.tid]?.imgURL
					: "");

			// Extra teamSeasonOverride check here because this could intentionally be undefined in the provided teamSeason
			t.imgURLSmall =
				teamSeason.imgURLSmall ??
				(Object.hasOwn(g, "teamInfoCache") && !teamSeasonOverride
					? g.get("teamInfoCache")[t.tid]?.imgURLSmall
					: undefined);
			t.colors = teamSeason.colors;
		} else if (Object.hasOwn(g, "teamInfoCache")) {
			t.region = g.get("teamInfoCache")[t.tid]?.region;
			t.name = g.get("teamInfoCache")[t.tid]?.name;
			t.abbrev = g.get("teamInfoCache")[t.tid]?.abbrev;
			t.imgURL = g.get("teamInfoCache")[t.tid]?.imgURL;
			t.imgURL = g.get("teamInfoCache")[t.tid]?.imgURL;
			t.imgURLSmall = g.get("teamInfoCache")[t.tid]?.imgURLSmall;
		} else {
			t.region = "";
			t.name = "";
			t.abbrev = "";
			t.imgURL = "";
			// imgURLSmall can be undefined. Probably imgURL should be too.
		}
	}

	// Colours are the one field above with no fallback, and it shows: rewatching
	// an old game drew both sides in the neutral default instead of the clubs'
	// own colours. Every sibling field falls back to teamInfoCache, but that
	// cache does not carry colors, so there was nothing for the same pattern to
	// reach for - and a teamSeason row without them (an imported real-players
	// history, or a row written before genSeasonRow started stamping them) fell
	// straight through to grey.
	//
	// The team record always has colours, and the current club's are a far better
	// answer for a past season than no colours at all.
	if (!t.colors && t.tid >= 0) {
		t.colors = (await idb.cache.teams.get(t.tid))?.colors;
	}

	if (!t.colors) {
		t.colors = DEFAULT_TEAM_COLORS;
	}

	return used;
};

export const makeAbbrevsUnique = <T extends { abbrev: string }>(
	teams: [T, T],
) => {
	if (teams[0].abbrev === teams[1].abbrev) {
		teams[0].abbrev = `${teams[0].abbrev}2`;
		teams[1].abbrev = `${teams[1].abbrev}1`;
	}
};

/**
 * Generate a box score.
 *
 * @memberOf views.gameLog
 * @param {number} gid Integer game ID for the box score (a negative number means no box score).
 * @return {Promise.Object} Resolves to an object containing the box score data (or a blank object).
 */
const proBoxScore = async (gid: number) => {
	// Still being played live: no box score till the final (liveGameGate.ts).
	if (gid >= 0 && (await getLiveGate()).hidden.has(gid)) {
		return { gid: -1, liveGid: gid };
	}

	const gameRaw = await getGame(gid);
	const college = isCollegeGid(gid);

	// If game doesn't exist (bad gid or deleted box scores), show nothing
	if (!gameRaw) {
		return { gid: -1 };
	}

	// Copy because team info is added to the game below
	const game = helpers.deepCopy(gameRaw);

	const allStarGame = isAllStarTid(game.teams[0].tid);
	let allStars: AllStars | undefined;

	if (allStarGame) {
		allStars = await idb.merged.allStars.get(game.season);

		if (!allStars) {
			return { gid: -1 };
		}
	}

	for (const i of [0, 1] as const) {
		const t = game.teams[i];
		await setTeamInfo(t, i, allStars, game);

		// Floating point errors make this off a bit
		t.min = Math.round(t.min);

		// Put injured players at the bottom, then sort by GS and roster position
		t.players.sort((a: any, b: any) => {
			// This sorts by starters first and minutes second, since .min is always far less than 1000 and gs is either 1 or 0. Then injured players are listed at the end, if they didn't play.
			return (
				b.gs * 100000 +
				b.min * 1000 -
				b.injury.gamesRemaining -
				(a.gs * 100000 + a.min * 1000 - a.injury.gamesRemaining)
			);
		});
	}
	makeAbbrevsUnique(game.teams as any);
	// A college tournament game: its tournament, region and round, each
	// side's seed.
	if (college) {
		await addTourney(game as any);
	}

	const wonInd = game.won.tid === game.teams[0].tid ? 0 : 1;
	const lostInd = wonInd === 0 ? 1 : 0;

	const overtimeText = helpers.overtimeText(game.overtimes, game.numPeriods);
	const overtime = overtimeText === "" ? "" : `(${overtimeText})`;

	game.numPeriods ??= 4;

	const game2 = {
		...game,
		overtime,

		// WARNING - won/lost . region/name/abbrev is used to distinguish between GameLog and LiveGame in BoxScore, so be careful if you change this!
		won: {
			...game.won,
			region: game.teams[wonInd].region,
			name: game.teams[wonInd].name,
			abbrev: game.teams[wonInd].abbrev,
			imgURL: game.teams[wonInd].imgURL,
			imgURLSmall: game.teams[wonInd].imgURLSmall,
			won: game.teams[wonInd].won,
			lost: game.teams[wonInd].lost,
			tied: game.teams[wonInd].tied,
			otl: game.teams[wonInd].otl,
			playoffs: game.teams[wonInd].playoffs,
			rank: game.teams[wonInd].rank,
			seed: (game.teams[wonInd] as { seed?: number }).seed,
			wonConf: game.teams[wonInd].wonConf,
			lostConf: game.teams[wonInd].lostConf,
		},
		lost: {
			...game.lost,
			region: game.teams[lostInd].region,
			name: game.teams[lostInd].name,
			abbrev: game.teams[lostInd].abbrev,
			imgURL: game.teams[lostInd].imgURL,
			imgURLSmall: game.teams[lostInd].imgURLSmall,
			won: game.teams[lostInd].won,
			lost: game.teams[lostInd].lost,
			tied: game.teams[lostInd].tied,
			otl: game.teams[lostInd].otl,
			playoffs: game.teams[lostInd].playoffs,
			rank: game.teams[lostInd].rank,
			seed: (game.teams[lostInd] as { seed?: number }).seed,
			wonConf: game.teams[lostInd].wonConf,
			lostConf: game.teams[lostInd].lostConf,
		},
	};

	// Fill in the automatic recap as this game's note when none has been filed,
	// so clicking into a box score shows a recap too (a real AI/manual note still
	// wins). Not persisted - the Note editor only writes on an explicit save.
	const collegeGames = college ? await schoolsGames(game) : undefined;
	if (!game2.note && !game.exhibition) {
		const autoNote = await getAutoRecapForGid({
			season: game.season,
			gid: game.gid,
			games: collegeGames,
		});
		if (autoNote) {
			game2.note = autoNote;
		}
	}

	// A saved live-sim replay lets the box score offer per-player highlight
	// reels (basketball only, matching the player game log page). Cheap
	// existence check - the actual play-by-play is only loaded when a button is
	// clicked. Mirrors the worker's hasLiveGameReplay: cache first, then the
	// persisted league store.
	let hasReplay = false;
	if (__SPORT === "basketball" && !game.exhibition && !college) {
		if (await idb.cache.liveGamePlayByPlay.get(gid)) {
			hasReplay = true;
		} else {
			try {
				const key = await (idb.league as any).getKey("liveGamePlayByPlay", gid);
				hasReplay = key !== undefined;
			} catch {
				// Store missing / read failed - no replay.
			}
		}
	}
	(game2 as any).hasReplay = hasReplay;

	// The lead over the game, who was on the floor when, and how each five did.
	if (__SPORT === "basketball") {
		const charts = getBoxScoreFlow(game);
		if (charts?.lineups) {
			// (Faces for everyone who played: any of them can be in a group
			// the box score shows, or picked for on/off.)
			charts.pics = await lineupPictures(
				charts.lineups.flatMap((lines) => lines.flatMap((line) => line.pids)),
			);
		}
		(game2 as any).charts = charts;
		// The season series and the standings, for the box score laid out as a
		// game recap (see LiveGame/gamecast/GameRecap) - cosmetic, never in the
		// way of the box score.
		try {
			(game2 as any).gamecast = await gamecastInfo(
				game,
				true,
				collegeGames ? { played: collegeGames } : undefined,
			);
		} catch {
			// The cards just don't show.
		}
		// A college game's line: the efficiency ratings' (as the live game's).
		if (college) {
			await putCollegeLine(game2 as any, game);
		}
		// The national network it was on, if any, for the banner's final (the
		// same pick as the live game's header - see nationalBroadcastOf). (No
		// pro network has a college game.)
		try {
			const national = college ? undefined : await nationalBroadcastOf(game);
			if (national) {
				(game2 as any).national = await nationalTag(national);
			}
		} catch {}
	}

	return game2;
};

export const boxScore = proBoxScore;

const updateTeamSeason = (inputs: ViewInput<typeof processInputs>) => {
	return {
		season: inputs.season,
		team: inputs.team,
		tid: inputs.tid,
	};
};

// EACH TEAM'S GAMES BEFORE AND AFTER THIS ONE (the game's banner's arrows,
// the refreshed look): from a list of the season's games by their teams - a
// past season's read from the database once and kept, this season's from the
// games in memory each time (more are played).
type SeasonGameRow = {
	gid: number;
	day: number | undefined;
	teams: [{ tid: number; pts: number }, { tid: number; pts: number }];
	overtimes: number;
	playoffs: boolean;
};
// One of the day's games for "all games this day": each side's look that
// season (as the box score's own banner has it: abbrev, logo, colors, a
// school's rank going in), its record then, the pregame line (the home
// side's spread), and each side's best game of it by game score - his
// points, rebounds and assists.
type DayLeader = {
	pid: number;
	name: string;
	pts: number;
	trb: number;
	ast: number;
};
type DayGameRow = Omit<SeasonGameRow, "teams"> & {
	teams: [DayGameSide, DayGameSide];
	spread?: number;
};
type DayGameSide = {
	tid: number;
	pts: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	lead?: DayLeader;
	abbrev?: string;
	imgURL?: string;
	imgURLSmall?: string;
	colors?: string[];
	rank?: number;
};
const num = (x: unknown) =>
	typeof x === "number" && Number.isFinite(x) ? x : 0;
const dayLeader = (players: any[] | undefined): DayLeader | undefined => {
	let best: { p: any; score: number } | undefined;
	for (const p of players ?? []) {
		if (!(num(p.min) > 0) || typeof p.name !== "string") {
			continue;
		}
		const score = helpers.gameScore({
			pts: num(p.pts),
			fg: num(p.fg),
			fga: num(p.fga),
			fta: num(p.fta),
			ft: num(p.ft),
			orb: num(p.orb),
			drb: num(p.drb),
			stl: num(p.stl),
			ast: num(p.ast),
			blk: num(p.blk),
			pf: num(p.pf),
			tov: num(p.tov),
		});
		if (!best || score > best.score) {
			best = { p, score };
		}
	}
	if (!best) {
		return undefined;
	}
	const p = best.p;
	return {
		pid: p.pid,
		name: p.name,
		pts: num(p.pts),
		trb: num(p.trb) || num(p.orb) + num(p.drb),
		ast: num(p.ast),
	};
};
const dayGameOf = async (
	row: SeasonGameRow,
	have?: Game,
): Promise<DayGameRow> => {
	const gm = have?.gid === row.gid ? have : await getGame(row.gid);
	if (!gm) {
		return row;
	}
	const side = async (i: 0 | 1): Promise<DayGameSide> => {
		const t = gm.teams[i];
		// (Its look that season, by the banner's own rules.)
		const look: any = { tid: t.tid, players: [] };
		await setTeamInfo(look, i, undefined, gm);
		return {
			...row.teams[i],
			abbrev: look.abbrev ?? "",
			imgURL: look.imgURL ?? "",
			...(look.imgURLSmall ? { imgURLSmall: look.imgURLSmall } : {}),
			...(look.colors ? { colors: look.colors } : {}),
			...(typeof look.rank === "number" ? { rank: look.rank } : {}),
			...(t.won !== undefined ? { won: t.won } : {}),
			...(t.lost !== undefined ? { lost: t.lost } : {}),
			...(t.tied !== undefined ? { tied: t.tied } : {}),
			...(t.otl !== undefined ? { otl: t.otl } : {}),
			...(__SPORT === "basketball" ? { lead: dayLeader(t.players) } : {}),
		};
	};
	return {
		...row,
		teams: [await side(0), await side(1)],
		...(typeof gm.spread === "number" ? { spread: gm.spread } : {}),
	};
};
const seasonGameRow = (gm: Game): SeasonGameRow => ({
	gid: gm.gid,
	day: gm.day,
	teams: [
		{ tid: gm.teams[0].tid, pts: gm.teams[0].pts },
		{ tid: gm.teams[1].tid, pts: gm.teams[1].pts },
	],
	overtimes: gm.overtimes ?? 0,
	playoffs: !!gm.playoffs,
});
// The season's games around a game, in the order they were played: every
// game of its season (a past season's kept). A college game's: its two
// schools' and its night's (its season's box scores are thousands, too many
// to read for one page), kept by gid for "all games this day". In order of
// day: an early-season event's later rounds are drawn, and numbered, after
// the schedule.
let seasonGamesKept: { key: string; rows: SeasonGameRow[] } | undefined;
const seasonGames = async (
	game: Game,
): Promise<{ rows: SeasonGameRow[]; loaded?: Map<number, Game> }> => {
	const season = game.season;
	if (isCollegeGid(game.gid)) {
		const loaded = new Map<number, Game>();
		for (const gm of [
			...(await schoolsGames(game)),
			...(await idb.merged.games.getAll({
				collegeDay: game.day ?? 0,
				season,
			})),
		]) {
			loaded.set(gm.gid, gm);
		}
		const rows = [...loaded.values()].map(seasonGameRow);
		rows.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid);
		return { rows, loaded };
	}
	const key = `${g.get("lid")}:${season}`;
	if (season !== g.get("season") && seasonGamesKept?.key === key) {
		return { rows: seasonGamesKept.rows };
	}
	const rows: SeasonGameRow[] = [];
	await idb.merged.games.getAll(
		{ season },
		{
			filter: (gm) => {
				rows.push(seasonGameRow(gm));
				return false;
			},
		},
	);
	rows.sort((a, b) => a.gid - b.gid);
	seasonGamesKept = { key, rows };
	return { rows };
};

const teamNav = async (gid: number) => {
	const game = gid >= 0 ? await getGame(gid) : undefined;
	if (!game) {
		return undefined;
	}
	const { rows, loaded } = await seasonGames(game);
	const nav: Record<number, { prev?: number; next?: number }> = {};
	for (const { tid } of game.teams as { tid: number }[]) {
		if (tid < 0) {
			continue;
		}
		let prev: number | undefined;
		let next: number | undefined;
		let passed = false;
		for (const { gid, teams } of rows) {
			if (gid === game.gid) {
				passed = true;
				continue;
			}
			if (teams[0].tid !== tid && teams[1].tid !== tid) {
				continue;
			}
			if (!passed) {
				prev = gid;
			} else {
				next = gid;
				break;
			}
		}
		nav[tid] = { prev, next };
	}
	// (And the rest of that day's games - "all games this day".)
	// (Not one still being played live.)
	const { hidden } = await getLiveGate();
	const day =
		game.day === undefined
			? []
			: await Promise.all(
					rows
						.filter((row) => row.day === game.day && !hidden.has(row.gid))
						.map((row) => dayGameOf(row, loaded?.get(row.gid) ?? game)),
				);
	return { teamNav: nav, dayGames: day };
};

// (Again after games are played - a team's next game may have been.)
const updateTeamNav = async ({
	inputs: { gid },
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("liveGames") ||
		gid !== prevInputs?.gid
	) {
		try {
			const got = await teamNav(gid);
			return { teamNav: got?.teamNav, dayGames: got?.dayGames };
		} catch {
			return { teamNav: undefined, dayGames: undefined };
		}
	}
};

/**
 * Update the displayed box score, as necessary.
 *
 * If the box score is already loaded, nothing is done.
 *
 * @memberOf views.gameLog
 * @param {number} inputs.gid Integer game ID for the box score (a negative number means no box score).
 */
const updateBoxScore = async ({
	inputs: { gid },
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		// A game note may have been added/edited (locally or synced from another
		// device) - reload so the box score picks it up.
		updateEvents.has("notes") ||
		// (One being played live goes final, or a day simmed past shows it.)
		updateEvents.has("liveGames") ||
		updateEvents.has("gameSim") ||
		gid !== prevInputs?.gid
	) {
		const game = await boxScore(gid);
		return { boxScore: game };
	}
};

// Every school's, by its tid (a school's game list).
const schoolAbbrevs = () => {
	const abbrevs: Record<number, string> = {};
	for (const [sid, s] of g.get("schoolInfoCache").entries()) {
		if (s) {
			abbrevs[schoolTid(sid)] = s.abbrev;
		}
	}
	return abbrevs;
};

export const loadAbbrevs = async (season: number) => {
	const abbrevs: Record<number, string> = {};
	for (const tid of ALL_STAR_GAME_TIDS) {
		abbrevs[tid] = ALL_STAR_GAME_ABBREV;
	}

	let loaded = false;

	// For historical seasons, look up old abbrevs
	if (g.get("season") !== season || g.get("phase") >= PHASE.PLAYOFFS) {
		const teamSeasons = await idb.merged.teamSeasons.getAll({ season });
		if (teamSeasons.length > 0) {
			for (const row of teamSeasons) {
				abbrevs[row.tid] = row.abbrev;
			}
			loaded = true;
		}
	}

	// If no old abbrevs found, or if this is the current season, use cache
	if (!loaded) {
		const teamInfoCache = g.get("teamInfoCache");
		for (const [tid, t] of teamInfoCache.entries()) {
			abbrevs[tid] = t.abbrev;
		}
	}

	return abbrevs;
};

// The list of games is added to incrementally, rather than being recomputed every time
const keepPrevOutput = {
	gamesList: keepType<{
		abbrevs: Record<number, string>;
		games: Game[];
		tid: number;
		season: number;
	}>(),
};

/**
 * Update the game log list, as necessary.
 *
 * If the game log list is already loaded, nothing is done. If the game log list is loaded and a new game has been played, update. If the game log list is not loaded, load it.
 *
 * @memberOf views.gameLog
 * @param {number} inputs.tid Team ID for the list of games (-1 for the All-Star Game).
 * @param {number} inputs.season Season for the list of games.
 * @param {number} inputs.gid Integer game ID for the box score (a negative number means no box score), which is used only for highlighting the relevant entry in the list.
 */
const updateGamesList = async ({
	inputs: { season, tid },
	updateEvents,
	prevOutput: { gamesList },
}: ViewArgs<typeof processInputs, typeof keepPrevOutput>) => {
	// Games still being played live are left out (liveGameGate.ts); with any
	// about, or one just over, the list is loaded again whole, as adding on
	// only newer games could never put one back.
	const { hidden } =
		season === g.get("season") ? await getLiveGate() : { hidden: new Set() };
	const reloadForLive =
		season === g.get("season") &&
		(updateEvents.has("liveGames") ||
			(updateEvents.has("gameSim") && hidden.size > 0));
	if (
		updateEvents.has("firstRun") ||
		!gamesList ||
		tid !== gamesList.tid ||
		season !== gamesList.season ||
		(updateEvents.has("gameSim") && season === g.get("season")) ||
		reloadForLive
	) {
		let games: Game[];
		let abbrevs: Record<number, string>;

		if (
			reloadForLive ||
			(gamesList && (tid !== gamesList.tid || season !== gamesList.season))
		) {
			// Switching to a new list
			games = [];
		} else {
			games = gamesList ? gamesList.games : [];
		}

		if (
			!gamesList ||
			season !== gamesList.season ||
			isSchoolTid(tid) !== isSchoolTid(gamesList.tid)
		) {
			// Load abbrevs for this season
			abbrevs = isSchoolTid(tid) ? schoolAbbrevs() : await loadAbbrevs(season);
		} else {
			abbrevs = gamesList.abbrevs;
		}

		const newGames = (
			await getProcessedGames({
				tid,
				season,
				loadedGames: games,
			})
		).filter((game) => !hidden.has(game.gid));

		if (games.length === 0) {
			games = newGames;
		} else {
			for (let i = newGames.length - 1; i >= 0; i--) {
				games.unshift(newGames[i]!);
			}
		}

		return {
			gamesList: {
				abbrevs,
				games,
				tid,
				season,
			},
		};
	}
};

// What the feed said about this game that night, when the league has the
// feed on. Keyed on the game, so paging through box scores refreshes it.
const updateReactions = async ({
	inputs: { gid },
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("gameAttributes") ||
		updateEvents.has("liveGames") ||
		gid !== prevInputs?.gid
	) {
		if (
			!g.get("socialFeed") ||
			gid < 0 ||
			isCollegeGid(gid) ||
			(await getLiveGate()).hidden.has(gid)
		) {
			return { reactions: undefined, reactionsGid: gid };
		}
		try {
			const game = await idb.merged.games.get(gid);
			if (!game || game.season !== g.get("season")) {
				return { reactions: undefined, reactionsGid: gid };
			}
			const reactions = await feedAbout({
				season: game.season,
				gid,
				day: game.day,
				limit: 8,
			});
			return { reactions, reactionsGid: gid };
		} catch (error) {
			console.error("gameLog: feed failed", error);
			return { reactions: undefined, reactionsGid: gid };
		}
	}
};

export default defineView({
	id: "gameLog",
	processInputs,
	keepPrevOutput,
	load: async (args) => {
		// Three sources at most per call, or Object.assign's typed overloads run
		// out and the view becomes any.
		return Object.assign(
			Object.assign(
				{},
				await updateBoxScore(args),
				await updateGamesList(args),
				updateTeamSeason(args.inputs),
			),
			await updateReactions(args),
			await updateTeamNav(args),
		);
	},
});
