import {
	collegeDayDate,
	isSchoolTid,
	schoolTid,
	sidOfTid,
} from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { decodeBoxTeam } from "../../common/collegeBox.ts";
import type { CollegeGame } from "../../common/collegeTypes.ts";
import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import getWinner from "../../common/getWinner.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { getBoxScoreFlow } from "../util/gameTimeline.ts";
import { lineupPictures } from "../util/lineupPictures.ts";
import {
	getCollegeGame,
	getSchoolGames,
	getSchools,
	getSchoolSeasons as getSchoolSeasonsFor,
} from "../core/collegeLevel/read.ts";

// The college level on the pro box score page (gameLog): a college game in
// the shape of a pro one, so the page draws it the same way.

const NUM_PERIODS = 2;

// Each school's record after each of its games this season, by gid.
const recordsAfter = (games: CollegeGame[], sid: number) => {
	const out = new Map<number, { won: number; lost: number }>();
	let won = 0;
	let lost = 0;
	for (const game of games) {
		if (game.won.sid === sid) {
			won += 1;
		} else {
			lost += 1;
		}
		out.set(game.gid, { won, lost });
	}
	return out;
};

export const collegeBoxScore = async (gid: number) => {
	const game = await getCollegeGame(gid);
	if (!game) {
		return { gid: -1 };
	}
	const schools = await getSchools();

	// Skills and jersey numbers aren't in the compact box score.
	const pids = game.teams.flatMap((t) =>
		(t.players ?? []).map((row) => row[0]),
	);
	const players = await idb.merged.players.getAll({ pids });
	const playersByPid = new Map(players.map((p) => [p.pid, p]));

	// +/- and blocks against (games played before they were kept: 0).
	const pmBa = new Map<number, [number, number]>();
	const flat = game.flow?.pmBa ?? [];
	for (let i = 0; i + 2 < flat.length; i += 3) {
		pmBa.set(flat[i]!, [flat[i + 1]!, flat[i + 2]!]);
	}

	const teams: any[] = [];
	for (const t of game.teams) {
		const decoded = decodeBoxTeam(t);
		let teamBa = 0;
		for (const row of decoded.players ?? []) {
			teamBa += pmBa.get(row.pid)?.[1] ?? 0;
		}
		const s = schools.get(t.sid);
		const record = recordsAfter(
			await getSchoolGames(t.sid, game.season),
			t.sid,
		).get(gid);
		teams.push({
			...decoded,
			tid: schoolTid(t.sid),
			pts: t.pts,
			ptsQtrs: t.ptsQtrs,
			min: 40 * 5 + 25 * Math.max(0, t.ptsQtrs.length - NUM_PERIODS),
			ba: teamBa,
			pm: 0,
			region: s?.region ?? "",
			name: s?.name ?? "",
			abbrev: s?.abbrev ?? "",
			imgURL: s ? (schoolLogo(s) ?? "") : "",
			imgURLSmall: s?.imgURLSmall,
			colors: s?.colors ?? DEFAULT_TEAM_COLORS,
			won: record?.won,
			lost: record?.lost,
			players: (decoded.players ?? [])
				.map((row) => {
					const p = playersByPid.get(row.pid);
					const ratings =
						p?.ratings.findLast((r) => r.season <= game.season) ??
						p?.ratings.at(-1);
					return {
						...row,
						ba: pmBa.get(row.pid)?.[1] ?? 0,
						pm: pmBa.get(row.pid)?.[0] ?? 0,
						skills: ratings?.skills ?? [],
						jerseyNumber: undefined,
						injury: {
							type: row.injury ?? "Healthy",
							gamesRemaining: row.injury ? 1 : 0,
						},
					};
				})
				.sort(
					(a, b) =>
						b.gs * 100000 +
						b.min * 1000 -
						b.injury.gamesRemaining -
						(a.gs * 100000 + a.min * 1000 - a.injury.gamesRemaining),
				),
		});
	}

	const winner = getWinner(teams as any);
	const wonInd = winner === 1 ? 1 : 0;
	const lostInd = wonInd === 0 ? 1 : 0;
	const side = (i: number) => {
		const t = teams[i]!;
		return {
			tid: t.tid,
			pts: t.pts,
			region: t.region,
			name: t.name,
			abbrev: t.abbrev,
			imgURL: t.imgURL,
			imgURLSmall: t.imgURLSmall,
			won: t.won,
			lost: t.lost,
		};
	};

	const overtimeText = helpers.overtimeText(game.overtimes, NUM_PERIODS);

	// The lead over the game, who was on the floor when, and how each five
	// did, as on a pro box score (gameLog.ts).
	let charts;
	if (game.flow) {
		charts = getBoxScoreFlow({
			...game.flow,
			teams: teams.map((t) => ({ players: t.players })),
		});
		if (charts?.lineups) {
			charts.pics = await lineupPictures(
				charts.lineups.flatMap((lines) => lines.flatMap((line) => line.pids)),
			);
		}
	}

	return {
		gid: game.gid,
		season: game.season,
		day: game.day,
		date: collegeDayDate(game.season, game.day),
		att: 0,
		numPeriods: NUM_PERIODS,
		numPlayersOnCourt: 5,
		overtimes: game.overtimes,
		overtime: overtimeText === "" ? "" : `(${overtimeText})`,
		neutralSite: game.neutralSite,
		clutchPlays: [],
		teams: teams as any[],
		won: side(wonInd),
		lost: side(lostInd),
		hasReplay: false,
		charts,
		note: game.note,
		college: true as const,
	};
};

// A school's games this season for the list beside the box score, in the pro
// game list's shape (gid, teams' tids and points).
export const collegeGamesList = async (tid: number, season: number) => {
	const games = isSchoolTid(tid)
		? await getSchoolGames(sidOfTid(tid), season)
		: [];
	return games
		.map((game) => ({
			gid: game.gid,
			day: game.day,
			season: game.season,
			numPeriods: NUM_PERIODS,
			overtimes: game.overtimes,
			neutralSite: game.neutralSite,
			teams: game.teams.map((t) => ({
				tid: schoolTid(t.sid),
				pts: t.pts,
			})),
		}))
		.reverse() as any[];
};

export const schoolAbbrevs = () => {
	const abbrevs: Record<number, string> = {};
	for (const [sid, s] of g.get("schoolInfoCache").entries()) {
		if (s) {
			abbrevs[schoolTid(sid)] = s.abbrev;
		}
	}
	return abbrevs;
};

// A school on the pro schedule page: its games to come and its results, in
// the shape of pro games, each side named by its branding (the page looks
// pro teams up by tid).
export const schoolSchedule = async (tid: number, season: number) => {
	const sid = sidOfTid(tid);
	const schools = await getSchools();
	const polls = g.get("schoolPolls");
	const ranks = new Map<number, number>();
	if (polls?.season === season && polls.weeks.length > 0) {
		for (const [i, sid2] of polls.weeks.at(-1)!.sids.entries()) {
			ranks.set(sid2, i + 1);
		}
	}
	const branding = (sid2: number) => {
		const s = schools.get(sid2);
		return {
			region: s?.region ?? "",
			name: s?.name ?? "",
			abbrev: s?.abbrev ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
			colors: s?.colors,
		};
	};

	// Each side's record after each game, as a pro box score keeps it.
	const games = await getSchoolGames(sid, season);
	const recordsBySid = new Map<
		number,
		Map<number, { won: number; lost: number }>
	>();
	for (const game of games) {
		for (const t of game.teams) {
			if (!recordsBySid.has(t.sid)) {
				recordsBySid.set(
					t.sid,
					recordsAfter(
						t.sid === sid ? games : await getSchoolGames(t.sid, season),
						t.sid,
					),
				);
			}
		}
	}
	const completed = games.map((game) => ({
		gid: game.gid,
		day: game.day,
		date: collegeDayDate(game.season, game.day),
		season: game.season,
		numPeriods: NUM_PERIODS,
		overtimes: game.overtimes,
		neutralSite: game.neutralSite,
		teams: game.teams.map((t) => ({
			tid: schoolTid(t.sid),
			pts: t.pts,
			...recordsBySid.get(t.sid)?.get(game.gid),
			branding: branding(t.sid),
		})),
	}));
	completed.reverse();

	const upcoming = [];
	if (season === g.get("season")) {
		const seasonRecords = new Map(
			(await getSchoolSeasonsFor(season)).map((ss) => [ss.sid, ss]),
		);
		const scheduled = (await idb.cache.collegeSchedule.getAll())
			.filter((game) => game.homeSid === sid || game.awaySid === sid)
			.sort((a, b) => a.day - b.day || a.gid - b.gid);
		for (const game of scheduled) {
			upcoming.push({
				gid: game.gid,
				day: game.day,
				date: collegeDayDate(season, game.day),
				season,
				teams: [game.homeSid, game.awaySid].map((sid2) => ({
					tid: schoolTid(sid2),
					won: seasonRecords.get(sid2)?.won ?? 0,
					lost: seasonRecords.get(sid2)?.lost ?? 0,
					rank: ranks.get(sid2),
					branding: branding(sid2),
				})),
			});
		}
	}

	return { completed, upcoming };
};
