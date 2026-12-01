import { PHASE } from "../../common/constants.ts";
import { dayNumber } from "../../common/calendarDates.ts";
import {
	isAllStarGame,
	isOffDay,
	isTradeDeadline,
} from "../../common/specialGames.ts";
import { teamLocation } from "../../common/teamLocation.ts";
import {
	teamDayCaption,
	teamDayOf,
	type TeamDayGame,
	type TeamDayShown,
} from "../../common/teamDay.ts";
import { helpers as commonHelpers } from "../../common/helpers.ts";
import { takeArenaLooks } from "../core/game/replayLooks.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import { getLiveGate } from "./liveGameGate.ts";
import { getPlannedPlayoffGames } from "./plannedPlayoffGames.ts";
import { inferRaceFromFace } from "./realisticFaces.ts";
import { teamThen } from "./teamThen.ts";

// WHAT A TEAM IS DOING TODAY (see common/teamDay.ts), read from the league as
// its pages show it: the phase, and its games, a game still being played live
// not played yet. One read of the season's games and schedule, kept in
// memory already - nothing new for a sim or a sync.

// Still in the playoffs: in this round and not knocked out of it (a series
// won, waiting on the next round), or in the play-in with a game to come.
const stillIn = async (
	tid: number,
	season: number,
	toCome: boolean,
): Promise<boolean> => {
	if (toCome) {
		return true;
	}
	const playoffSeries = await idb.cache.playoffSeries.get(season);
	if (!playoffSeries) {
		return false;
	}
	const rnd = playoffSeries.currentRound;
	if (rnd === -1) {
		// Waiting out the play-in on a first round spot of its own.
		return (playoffSeries.series[0] ?? []).some(
			({ home, away }) =>
				(home.tid === tid && !home.pendingPlayIn) ||
				(away?.tid === tid && !away.pendingPlayIn),
		);
	}
	const toWin = helpers.numGamesToWinRound(rnd);
	for (const { home, away } of playoffSeries.series[rnd] ?? []) {
		if (home.tid === tid) {
			return !away || away.won < toWin;
		}
		if (away?.tid === tid) {
			return home.won < toWin;
		}
	}
	return false;
};

export const getTeamDay = async (
	tid: number,
): Promise<TeamDayShown | undefined> => {
	const season = g.get("season");
	const t = await idb.cache.teams.get(tid);
	if (!t || t.disabled) {
		return;
	}
	const gate = await getLiveGate();
	const phase = gate.phase ?? g.get("phase");

	const played = (await idb.cache.games.getAll()).filter(
		(game) => game.season === season,
	);
	const schedule = (await idb.cache.schedule.getAll()).filter(
		(game) => !isOffDay(game.homeTid, game.awayTid),
	);
	const planned = await getPlannedPlayoffGames();

	// On the NBA calendar each night is its date's day number; off it, the
	// schedule's day (a season with some of each is read as days).
	const dated =
		played.every((game) => game.date !== undefined) &&
		schedule.every((game) => game.date !== undefined) &&
		played.length + schedule.length > 0;
	const at = (game: { day?: number; date?: string }) =>
		dated ? dayNumber(game.date!) : (game.day ?? 0);

	const games: TeamDayGame[] = [];
	let liveGid: number | undefined;
	let allStar: number | undefined;
	let tradeDeadline: number | undefined;
	let lastNight: number | undefined;
	for (const game of played) {
		const [home, away] = game.teams;
		if (isAllStarGame(home.tid, away.tid)) {
			allStar = at(game);
			continue;
		}
		const hidden = gate.hidden.has(game.gid);
		if (!hidden) {
			lastNight = Math.max(lastNight ?? -Infinity, at(game));
		}
		if (home.tid !== tid && away.tid !== tid) {
			continue;
		}
		if (hidden) {
			liveGid = game.gid;
		}
		games.push({
			gid: game.gid,
			at: at(game),
			homeTid: home.tid,
			awayTid: away.tid,
			played: !hidden,
		});
	}
	let today: number | undefined;
	const listed = new Set<string>();
	for (const game of schedule) {
		today = Math.min(today ?? Infinity, at(game));
		if (isAllStarGame(game.homeTid, game.awayTid)) {
			allStar = at(game);
		} else if (isTradeDeadline(game.homeTid, game.awayTid)) {
			tradeDeadline = at(game);
		} else if (game.homeTid === tid || game.awayTid === tid) {
			listed.add(`${game.date}:${game.homeTid}:${game.awayTid}`);
			games.push({
				gid: game.gid,
				at: at(game),
				homeTid: game.homeTid,
				awayTid: game.awayTid,
				played: false,
			});
		}
	}
	if (dated) {
		let gid = -1;
		for (const game of planned) {
			if (
				(game.homeTid === tid || game.awayTid === tid) &&
				!listed.has(`${game.date}:${game.homeTid}:${game.awayTid}`)
			) {
				games.push({
					gid: gid--,
					at: dayNumber(game.date),
					homeTid: game.homeTid,
					awayTid: game.awayTid,
					played: false,
				});
			}
		}
	}

	const teams = await idb.cache.teams.getAll();
	const cities = new Map<number, string>();
	for (const team of teams) {
		cities.set(
			team.tid,
			teamLocation({ region: team.region, homeCity: team.homeCity })?.city ??
				team.region,
		);
	}

	let champion = false;
	if (phase === PHASE.DRAFT_LOTTERY) {
		const ts = await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [
			season,
			tid,
		]);
		const numRounds = g.get("numGamesPlayoffSeries", season).length;
		champion = ts !== undefined && ts.playoffRoundsWon === numRounds;
	}

	const day = teamDayOf({
		tid,
		phase,
		dated,
		today,
		games,
		liveGid,
		allStar,
		tradeDeadline,
		alive:
			phase === PHASE.PLAYOFFS
				? await stillIn(
						tid,
						season,
						games.some((game) => !game.played),
					)
				: undefined,
		champion,
		lastNight,
		cityOf: (tid2) => cities.get(tid2) ?? String(tid2),
	});
	const byTid = new Map(teams.map((team) => [team.tid, team]));
	return {
		day,
		caption: teamDayCaption(day, (tid2) => byTid.get(tid2)),
		colors: t.colors,
	};
};

// WHAT ITS 3D PICTURE IS MADE FROM (see court3d/teamDay/TeamDayStage.tsx):
// the team as it looks this season - its colors, logo, uniform, building -
// and the men on it now, as big as they are, the best of them first. And
// `vs`, who it plays that day: them and their building too (a shootaround
// on the road is in it).
export const getTeamDayScene = async ({
	tid,
	vs,
}: {
	tid: number;
	vs?: number;
}) => {
	if (__SPORT !== "basketball") {
		return null;
	}
	const season = g.get("season");
	const team = await teamThen(tid, season);
	if (!team) {
		return null;
	}
	const them = vs === undefined ? undefined : await teamThen(vs, season);
	const roster = (await idb.cache.players.indexGetAll("playersByTid", tid))
		.toSorted((a, b) => a.rosterOrder - b.rosterOrder)
		.map((p) => {
			const r = p.ratings.at(-1);
			return {
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				pos: r?.pos,
				jerseyNumber: commonHelpers.getJerseyNumber(p) ?? "",
				hgt: p.hgt,
				weight: p.weight,
				ovr: r?.ovr ?? 0,
				age: season - p.born.year,
				// (Hurt: he travels all the same, in his own clothes.)
				hurt: p.injury.gamesRemaining > 0,
				race: p.face ? inferRaceFromFace(p.face) : undefined,
			};
		});
	// The seasons it won it all (its banners): none of this one's till the
	// playoffs are over, as its pages show them.
	const gate = await getLiveGate();
	const over = (gate.phase ?? g.get("phase")) > PHASE.PLAYOFFS;
	const titles = (await idb.merged.teamSeasons.getAll({ tid }))
		.filter(
			(ts) =>
				(ts.season < season || (ts.season === season && over)) &&
				ts.playoffRoundsWon >= 0 &&
				ts.playoffRoundsWon ===
					g.get("numGamesPlayoffSeries", ts.season).length,
		)
		.map((ts) => ts.season)
		.toSorted((a, b) => a - b);
	return {
		season,
		team,
		arena: await takeArenaLooks(tid, season),
		titles,
		players: roster,
		...(them
			? { vs: { team: them, arena: await takeArenaLooks(them.tid, season) } }
			: {}),
	};
};
