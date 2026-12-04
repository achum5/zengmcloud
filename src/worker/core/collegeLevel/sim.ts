import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	PLAYER,
} from "../../../common/constants.ts";
import type {
	CollegeBoxPlayer,
	CollegeBoxTeam,
	CollegeGame,
	CollegeScheduleGame,
	CollegeStatsRow,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import type { GameAttributesLeague, Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { GameSim, player } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { processTeam } from "../game/loadTeams.ts";
import { schoolSeasonRid } from "./season.ts";

// College games run on the pro game engine. The college rules are swapped in
// around each batch of sims and swapped back before anything else can run
// (the sims are synchronous), so a pro game never sees them.

// GameSim's team ids for schools, far from any pro tid, so nothing in the
// sim can mistake a school for the user's pro team.
export const SCHOOL_ID_OFFSET = 100000;

export const COLLEGE_RULES: Partial<GameAttributesLeague> = {
	numPeriods: 2,
	quarterLength: 20,
	foulsNeededToFoulOut: 5,
	foulsUntilBonus: [7, 4, 2],
	homeCourtAdvantage: 1.5,
	// Tuned to D1 averages (the October college build): at college talent
	// levels the pro sim takes too few threes, fouls too little and misses
	// too many free throws.
	threePointTendencyFactor: 3,
	foulRateFactor: 1.7,
	ftAccuracyFactor: 1.3,
	orbFactor: 1.05,
	pace: 84,
	// The pro league's own tweaks never carry over.
	twoPointAccuracyFactor: 1,
	threePointAccuracyFactor: 1,
	turnoverFactor: 1,
	stealFactor: 1,
	blockFactor: 1,
	assistFactor: 1,
	threePointers: true,
	numPlayersOnCourt: 5,
	elam: false,
	elamASG: false,
	rotationPlans: false,
};

export const withCollegeRules = <T>(run: () => T): T => {
	const saved = new Map<string, unknown>();
	for (const key of Object.keys(
		COLLEGE_RULES,
	) as (keyof GameAttributesLeague)[]) {
		saved.set(key, g.getRaw(key));
		g.setWithoutSavingToDB(key, COLLEGE_RULES[key] as any);
	}
	try {
		return run();
	} finally {
		for (const [key, value] of saved) {
			g.setWithoutSavingToDB(key as keyof GameAttributesLeague, value as any);
		}
	}
};

const BOX_STATS = [
	"gs",
	"min",
	"pts",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"tov",
	"stl",
	"blk",
	"pf",
] as const;
const TEAM_STATS = BOX_STATS.filter((key) => key !== "gs" && key !== "min");

const loadSchool = async (
	sid: number,
	players: Player[],
	ss: SchoolSeason | undefined,
) => {
	// Best first: the sim starts the first five and leans on the top of the
	// roster. (Copies, so the cached players aren't changed unsaved.)
	const sorted = [...players]
		.sort((a, b) => b.value - a.value)
		.map((p, i) => ({ ...p, rosterOrder: i }));
	return processTeam(
		{
			tid: SCHOOL_ID_OFFSET + sid,
			playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
		},
		{
			won: ss?.won ?? 0,
			lost: ss?.lost ?? 0,
			tied: 0,
			otl: 0,
			cid: ss?.cid ?? 0,
			did: ss?.cid ?? 0,
		},
		sorted,
	);
};

const round1 = (x: number) => Math.round(x * 10) / 10;

// Plays these college games (all on one college day) and saves everything:
// box scores, school records, player stat lines, injuries.
export const simCollegeGames = async (schedule: CollegeScheduleGame[]) => {
	if (schedule.length === 0) {
		return;
	}
	const season = g.get("season");

	const playing = new Set<number>();
	for (const game of schedule) {
		playing.add(game.homeSid);
		playing.add(game.awaySid);
	}
	const rosters = new Map<number, Player[]>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		const sid = p.school?.sid;
		if (sid !== undefined && playing.has(sid)) {
			const list = rosters.get(sid) ?? [];
			list.push(p);
			rosters.set(sid, list);
		}
	}
	const schoolSeasons = new Map<number, SchoolSeason>();
	for (const sid of playing) {
		const ss = await idb.cache.schoolSeasons.get(schoolSeasonRid(season, sid));
		if (ss) {
			schoolSeasons.set(sid, ss);
		}
	}
	const loaded = new Map<number, any>();
	for (const sid of playing) {
		loaded.set(
			sid,
			await loadSchool(sid, rosters.get(sid) ?? [], schoolSeasons.get(sid)),
		);
	}

	const results = withCollegeRules(() =>
		schedule.map((game) => {
			// (A school plays once a college day, so each loaded team is used
			// once.)
			const teams = [loaded.get(game.homeSid), loaded.get(game.awaySid)];
			return {
				game,
				result: new GameSim({
					gid: game.gid,
					day: game.day,
					teams: teams as any,
					doPlayByPlay: false,
					homeCourtFactor: 1,
					neutralSite: !!game.neutralSite,
					allStarGame: false,
					baseInjuryRate: g.get("injuryRate"),
				} as any).run() as any,
			};
		}),
	);

	const playersByPid = new Map<number, Player>();
	for (const list of rosters.values()) {
		for (const p of list) {
			playersByPid.set(p.pid, p);
		}
	}
	const touched = new Set<Player>();

	for (const { game, result } of results) {
		const box: CollegeBoxTeam[] = [];
		for (const t of result.team) {
			const sid = t.id - SCHOOL_ID_OFFSET;
			const row: any = { sid, pts: t.stat.pts, ptsQtrs: t.stat.ptsQtrs };
			for (const key of TEAM_STATS) {
				row[key] = t.stat[key] ?? 0;
			}
			row.players = t.player
				.filter((p: any) => p.stat.min > 0 || p.injury.gamesRemaining > 0)
				.map((p: any) => {
					const out: any = { pid: p.id, name: p.name, pos: p.pos };
					for (const key of BOX_STATS) {
						out[key] = key === "min" ? round1(p.stat.min) : (p.stat[key] ?? 0);
					}
					return out as CollegeBoxPlayer;
				});
			box.push(row as CollegeBoxTeam);

			// Stat lines and injuries.
			for (const p of t.player) {
				const pp = playersByPid.get(p.id);
				if (!pp) {
					continue;
				}
				if (p.newInjury) {
					// The sim only says he got hurt; how badly is drawn here, as
					// for a pro (writePlayerStats), at an average training staff.
					// A new injury on top of an old one keeps the longer.
					const injury = player.injury(DEFAULT_LEVEL);
					const boxRow = row.players.find(
						(bp: CollegeBoxPlayer) => bp.pid === p.id,
					);
					if (boxRow) {
						boxRow.injury = injury.type;
					}
					if (injury.gamesRemaining > pp.injury.gamesRemaining) {
						pp.injury = injury;
					}
					touched.add(pp);
				} else if (pp.injury.gamesRemaining > 0) {
					pp.injury.gamesRemaining -= 1;
					if (pp.injury.gamesRemaining <= 0) {
						pp.injury = { type: "Healthy", gamesRemaining: 0 };
					}
					touched.add(pp);
				}
				if (p.stat.min > 0) {
					const rid = collegeStatsRid(season, p.id);
					const statsRow =
						(await idb.cache.collegeStats.get(rid)) ??
						newCollegeStatsRow(season, p.id, sid);
					statsRow.gp += 1;
					for (const key of BOX_STATS) {
						statsRow[key] += p.stat[key] ?? 0;
					}
					await idb.cache.collegeStats.put(statsRow);
				}
			}
		}

		const [home, away] = box as [CollegeBoxTeam, CollegeBoxTeam];
		const homeWon = home.pts > away.pts;
		const winner = homeWon ? home : away;
		const loser = homeWon ? away : home;
		const collegeGame: CollegeGame = {
			gid: game.gid,
			season,
			day: game.day,
			kind: game.kind,
			overtimes: result.overtimes,
			teams: [home, away],
			won: { sid: winner.sid, pts: winner.pts },
			lost: { sid: loser.sid, pts: loser.pts },
		};
		if (game.neutralSite) {
			collegeGame.neutralSite = true;
		}
		await idb.cache.collegeGames.put(collegeGame);

		// The two schools' records.
		for (const [t, other, isHome] of [
			[home, away, true],
			[away, home, false],
		] as const) {
			const ss = schoolSeasons.get(t.sid);
			if (!ss) {
				continue;
			}
			const won = t.pts > other.pts;
			ss.gp += 1;
			ss.pts += t.pts;
			ss.oppPts += other.pts;
			if (won) {
				ss.won += 1;
				ss.streak = ss.streak > 0 ? ss.streak + 1 : 1;
			} else {
				ss.lost += 1;
				ss.streak = ss.streak < 0 ? ss.streak - 1 : -1;
			}
			if (game.kind === "conf") {
				if (won) {
					ss.wonConf += 1;
				} else {
					ss.lostConf += 1;
				}
			}
			if (!game.neutralSite) {
				if (isHome) {
					if (won) {
						ss.wonHome += 1;
					} else {
						ss.lostHome += 1;
					}
				} else if (won) {
					ss.wonAway += 1;
				} else {
					ss.lostAway += 1;
				}
			}
			await idb.cache.schoolSeasons.put(ss);
		}

		await idb.cache.collegeSchedule.delete(game.gid);
	}

	for (const p of touched) {
		await idb.cache.players.put(p);
	}
};

export const collegeStatsRid = (season: number, pid: number) =>
	`${season}-${pid}`;

export const newCollegeStatsRow = (
	season: number,
	pid: number,
	sid: number,
): CollegeStatsRow => ({
	rid: collegeStatsRid(season, pid),
	pid,
	season,
	sid,
	gp: 0,
	gs: 0,
	min: 0,
	pts: 0,
	fg: 0,
	fga: 0,
	tp: 0,
	tpa: 0,
	ft: 0,
	fta: 0,
	orb: 0,
	drb: 0,
	ast: 0,
	tov: 0,
	stl: 0,
	blk: 0,
	pf: 0,
});
