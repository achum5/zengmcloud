import {
	COLLEGE_BOX_STATS,
	COLLEGE_POSTSEASON_KINDS,
	COLLEGE_TEAM_STATS,
	type CollegeGame,
	type CollegeGameKind,
	type CollegeScheduleGame,
	type LegacyCollegeScheduleGame,
} from "./collegeTypes.ts";
import { collegeDayDate, schoolTid } from "./college.ts";

// COLLEGE GAMES SAVED BEFORE 12-05 (league database version 91), compact
// rows of numbers, turned into the pro game every college game is now
// (CollegeGame): by the database upgrade and a league file's import.
type LegacyTeam = {
	sid: number;
	pts: number;
	ptsQtrs: number[];
	stats: number[];
	players?: (number | string)[][];
	won?: number;
	lost?: number;
};
export type LegacyCollegeGame = {
	gid: number;
	season: number;
	day: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
	overtimes: number;
	teams: [LegacyTeam, LegacyTeam];
	won: { sid: number; pts: number };
	lost: { sid: number; pts: number };
	flow?: {
		numPlayersOnCourt: number;
		shifts?: number[];
		shiftSecs?: number[];
		onFloor?: number[];
		stints?: number[];
		scoring?: number[];
		scorers?: number[];
		periodEnds?: number[];
		pmBa?: number[];
	};
	note?: string;
	noteBool?: 1;
};

export const isLegacyCollegeGame = (game: any): game is LegacyCollegeGame =>
	!!game && typeof game.teams?.[0]?.sid === "number";

const COLLEGE_NUM_PERIODS = 2;

export const proGameOfLegacy = (old: LegacyCollegeGame): CollegeGame => {
	const pmBa = new Map<number, [number, number]>();
	const flat = old.flow?.pmBa ?? [];
	for (let i = 0; i + 2 < flat.length; i += 3) {
		pmBa.set(flat[i]!, [flat[i + 1]!, flat[i + 2]!]);
	}
	const teams = old.teams.map((t) => {
		const team: any = {
			tid: schoolTid(t.sid),
			pts: t.pts,
			ptsQtrs: t.ptsQtrs,
			min: 40 * 5 + 25 * Math.max(0, t.ptsQtrs.length - COLLEGE_NUM_PERIODS),
			won: t.won,
			lost: t.lost,
			players: [],
			ba: 0,
			pm: 0,
		};
		for (const [i, key] of COLLEGE_TEAM_STATS.entries()) {
			team[key] = t.stats[i] ?? 0;
		}
		team.pts = t.pts;
		for (const row of t.players ?? []) {
			const pid = row[0] as number;
			const p: any = {
				pid,
				name: row[1],
				pos: row[2],
				gp: 1,
				skills: [],
				jerseyNumber: undefined,
			};
			for (const [i, key] of COLLEGE_BOX_STATS.entries()) {
				p[key] = row[3 + i] ?? 0;
			}
			const injury = row[3 + COLLEGE_BOX_STATS.length];
			p.injury =
				typeof injury === "string"
					? { type: injury, gamesRemaining: 1, newThisGame: true }
					: { type: "Healthy", gamesRemaining: 0 };
			p.pm = pmBa.get(pid)?.[0] ?? 0;
			p.ba = pmBa.get(pid)?.[1] ?? 0;
			team.ba += p.ba;
			team.players.push(p);
		}
		return team;
	}) as CollegeGame["teams"];

	const game: CollegeGame = {
		gid: old.gid,
		season: old.season,
		day: old.day,
		date: collegeDayDate(old.season, old.day),
		kind: old.kind,
		att: 0,
		clutchPlays: [],
		numPeriods: COLLEGE_NUM_PERIODS,
		numPlayersOnCourt: old.flow?.numPlayersOnCourt ?? 5,
		overtimes: old.overtimes,
		teams,
		won: { tid: schoolTid(old.won.sid), pts: old.won.pts },
		lost: { tid: schoolTid(old.lost.sid), pts: old.lost.pts },
	};
	if (old.neutralSite) {
		game.neutralSite = true;
	}
	if (COLLEGE_POSTSEASON_KINDS.has(old.kind)) {
		game.playoffs = true;
	}
	for (const key of [
		"shifts",
		"shiftSecs",
		"onFloor",
		"stints",
		"scoring",
		"scorers",
		"periodEnds",
	] as const) {
		const value = old.flow?.[key];
		if (value) {
			game[key] = value;
		}
	}
	if (old.note !== undefined) {
		game.note = old.note;
		game.noteBool = 1;
	}
	return game;
};

// A college game to be played as saved before 12-05 (league database
// version 95: the collegeSchedule store, by sids), as the pro schedule row
// it is now. Any other row as it is.
export const isLegacyCollegeScheduleGame = (
	game: any,
): game is LegacyCollegeScheduleGame =>
	!!game && typeof game.homeSid === "number";

export const collegeScheduleOfLegacy = (
	old: LegacyCollegeScheduleGame | CollegeScheduleGame,
): CollegeScheduleGame => {
	if (!isLegacyCollegeScheduleGame(old)) {
		return old;
	}
	const { homeSid, awaySid, ...rest } = old;
	return {
		...rest,
		homeTid: schoolTid(homeSid),
		awayTid: schoolTid(awaySid),
	};
};
