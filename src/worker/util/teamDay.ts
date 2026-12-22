import { PHASE, PLAYER } from "../../common/constants.ts";
import { dayNumber } from "../../common/calendarDates.ts";
import {
	isAllStarGame,
	isOffDay,
	isTradeDeadline,
} from "../../common/specialGames.ts";
import { teamLocation } from "../../common/teamLocation.ts";
import type { Game } from "../../common/types.ts";
import {
	teamDayCaption,
	teamDayOf,
	type TeamDayGame,
	type TeamDayShown,
} from "../../common/teamDay.ts";
import { helpers as commonHelpers } from "../../common/helpers.ts";
import { takeArenaLooks } from "../core/game/replayLooks.ts";
import getPayroll from "../core/team/getPayroll.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import helpers from "./helpers.ts";
import { getLiveGate, getPlayoffSeriesShown } from "./liveGameGate.ts";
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
	const playoffSeries = await getPlayoffSeriesShown(season);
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

// The win that took a playoff series: its wins in it, after this one, as
// many as the round takes.
const tookSeries = (
	game: {
		teams: Game["teams"];
		numGamesToWinSeries?: number;
		playoffs?: boolean;
	},
	tid: number,
) => {
	const mine = game.teams[0].tid === tid ? game.teams[0] : game.teams[1];
	const theirs = mine === game.teams[0] ? game.teams[1] : game.teams[0];
	return (
		!!game.playoffs &&
		game.numGamesToWinSeries !== undefined &&
		mine.playoffs !== undefined &&
		mine.pts > theirs.pts &&
		mine.playoffs.won >= game.numGamesToWinSeries
	);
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
			...(hidden
				? {}
				: {
						pts: [home.pts, away.pts] as [number, number],
						...(game.playoffs ? { playoffs: true } : {}),
						...(tookSeries(game, tid) ? { clinched: true } : {}),
					}),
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
		season,
		cityOf: (tid2) => cities.get(tid2) ?? String(tid2),
	});
	const byTid = new Map(teams.map((team) => [team.tid, team]));
	return {
		day,
		caption: teamDayCaption(day, (tid2) => byTid.get(tid2)),
		colors: t.colors,
	};
};

// The seasons a team won it all (its banners - in its gym too, see
// court3d/teamDay/gymScene.ts), first to last: none of this one's till the
// playoffs are over, as its pages show them.
export const titlesOf = async (tid: number, season: number) => {
	const gate = await getLiveGate();
	const over = (gate.phase ?? g.get("phase")) > PHASE.PLAYOFFS;
	return (await idb.merged.teamSeasons.getAll({ tid }))
		.filter(
			(ts) =>
				(ts.season < season || (ts.season === season && over)) &&
				ts.playoffRoundsWon >= 0 &&
				ts.playoffRoundsWon ===
					g.get("numGamesPlayoffSeries", ts.season).length,
		)
		.map((ts) => ts.season)
		.toSorted((a, b) => a - b);
};

// WHAT ITS 3D PICTURE IS MADE FROM (see court3d/teamDay/TeamDayStage.tsx):
// the team as it looks this season - its colors, logo, uniform, building -
// and the men on it now, as big as they are, the best of them first. And
// `vs`, who it plays that day: them and their building too (a shootaround
// on the road is in it). And `war`, what is up on its war room's boards
// (see warBoards).
export const getTeamDayScene = async ({
	tid,
	vs,
	war,
}: {
	tid: number;
	vs?: number;
	war?: boolean;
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
				// What it is and how long he is out, as his page has it.
				...(p.injury.gamesRemaining > 0
					? {
							injury: {
								type: p.injury.type,
								out: p.injury.gamesRemaining,
							},
						}
					: {}),
				race: p.face ? inferRaceFromFace(p.face) : undefined,
			};
		});
	const titles = await titlesOf(tid, season);
	return {
		season,
		team,
		arena: await takeArenaLooks(tid, season),
		titles,
		players: roster,
		...(them
			? { vs: { team: them, arena: await takeArenaLooks(them.tid, season) } }
			: {}),
		...(war ? { war: await warBoards(tid, season) } : {}),
	};
};

// WHAT IS UP ON A WAR ROOM'S BOARDS (see court3d/teamDay/warRoomScene.ts):
// every team's men, as each lists them; the draft to come - whose pick each
// is and who has gone - its prospects and the free agents, the best first
// as its pages rank them (by what is seen of them, not by what they are).
// Names and where they play: nothing else of anybody - and its own payroll
// against the cap.
const MOST = 40;
const warBoards = async (tid: number, season: number) => {
	const phase = (await getLiveGate()).phase ?? g.get("phase");
	// (The class to come: next summer's, once this one's draft is done.)
	const draftYear = phase > PHASE.DRAFT ? season + 1 : season;
	const everybody = await idb.cache.players.indexGetAll("playersByTid", [
		PLAYER.UNDRAFTED,
		Infinity,
	]);
	const man = (p: (typeof everybody)[number]) => ({
		name: p.lastName,
		pos: p.ratings.at(-1)?.pos ?? "",
	});
	const best = (ps: typeof everybody) =>
		ps
			.toSorted((a, b) => b.valueFuzz - a.valueFuzz)
			.slice(0, MOST)
			.map(man);
	const teams = (await idb.cache.teams.getAll())
		.filter((t) => !t.disabled)
		.map((t) => ({
			tid: t.tid,
			abbrev: t.abbrev,
			region: t.region,
			name: t.name,
			colors: t.colors,
			cid: t.cid,
			players: everybody
				.filter((p) => p.tid === t.tid)
				.toSorted((a, b) => a.rosterOrder - b.rosterOrder)
				.map(man),
		}));
	// This summer's draft: each pick to come in its order (none, till the
	// order is set), and who has gone already.
	const picks =
		phase > PHASE.DRAFT
			? []
			: (await idb.cache.draftPicks.getAll())
					.filter((dp) => dp.season === season && dp.pick > 0)
					.toSorted((a, b) => a.round - b.round || a.pick - b.pick)
					.map((dp) => ({ round: dp.round, pick: dp.pick, tid: dp.tid }));
	const drafted = everybody
		.filter((p) => p.draft.year === season && p.draft.round > 0 && p.tid >= 0)
		.toSorted(
			(a, b) => a.draft.round - b.draft.round || a.draft.pick - b.draft.pick,
		)
		.map((p) => ({
			round: p.draft.round,
			pick: p.draft.pick,
			tid: p.draft.tid,
			name: p.lastName,
		}));
	return {
		teams,
		prospects: best(
			everybody.filter(
				(p) => p.tid === PLAYER.UNDRAFTED && p.draft.year === draftYear,
			),
		),
		freeAgents: best(everybody.filter((p) => p.tid === PLAYER.FREE_AGENT)),
		picks,
		drafted: phase === PHASE.DRAFT ? drafted : [],
		payroll: await getPayroll(tid),
		cap: g.get("salaryCap"),
	};
};
