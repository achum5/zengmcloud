import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	PLAYER,
} from "../../../common/constants.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_POSTSEASON_KINDS,
	type CollegeBoxPlayerRow,
	type CollegeBoxTeam,
	type CollegeGame,
	type CollegeScheduleGame,
	type CollegeStatsRow,
	type SchoolSeason,
} from "../../../common/collegeTypes.ts";
import type { GameAttributesLeague, Player } from "../../../common/types.ts";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { GameSim, player } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { processTeam } from "../game/loadTeams.ts";
import { schoolSeasonRid } from "./season.ts";
import { type CollegeGameToPlay, playCollegeGame } from "./simGame.ts";
import { playedAhead } from "./helper.ts";
import { schoolGameMoney, schoolLevelLastThree } from "./budget.ts";
import { lineupOrder, playingTimeOf, rotationOf } from "./lineup.ts";
import { collegeFeatsOf } from "./feats.ts";
import { logFeat } from "./events.ts";

// College games run on the pro game engine. The college rules are swapped in
// around each batch of sims and swapped back before anything else can run
// (the sims are synchronous), so a pro game never sees them.

// GameSim's team ids for schools, far from any pro tid, so nothing in the
// sim can mistake a school for the user's pro team.
export const SCHOOL_ID_OFFSET = SCHOOL_TID_OFFSET;

export const COLLEGE_RULES: Partial<GameAttributesLeague> = {
	numPeriods: 2,
	quarterLength: 20,
	foulsNeededToFoulOut: 5,
	foulsUntilBonus: [7, 4, 2],
	// About 3.3 points a game, as in D1 (1.5 gave 2).
	homeCourtAdvantage: 2.5,
	// Tuned to D1 averages (the October college build): at college talent
	// levels the pro sim fouls too little and misses too many free throws.
	// Threes: a college shooter picks them like a pro who stands where he
	// does among his peers (COLLEGE_THREE_TENDENCY_SHIFT, simGame.ts), then a
	// little more often, for the D1 mix (about 40% of shots from three, the
	// pro sim about 33%). 3.5 here alone pinned every decent shooter at 100%
	// threes; nobody can reach 100% at up to 1.49.
	threePointTendencyFactor: 1.3,
	foulRateFactor: 1.7,
	ftAccuracyFactor: 1.75,
	orbFactor: 1.05,
	pace: 88,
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

const BOX_STATS = COLLEGE_BOX_STATS;
const MIN = BOX_STATS.indexOf("min");

const loadSchool = async (
	sid: number,
	players: Player[],
	ss: SchoolSeason | undefined,
) => {
	// Best first (or as its coach set the lineup): the sim starts the first
	// five and leans on the top of the roster. (Copies, so the cached
	// players aren't changed unsaved.)
	const school = await idb.cache.schools.get(sid);
	const sorted = lineupOrder(players, school).map((p, i) => ({
		...p,
		rosterOrder: i,
	}));
	const t = await processTeam(
		{
			tid: SCHOOL_ID_OFFSET + sid,
			playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
			// Its coach's plan, when the league runs rotation plans (GameSim
			// follows one only then, as for a pro team).
			rotation: rotationOf(school),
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
	// (processTeam sets every non-user team's playing time back to 1.)
	for (const p of t.player) {
		p.ptModifier = playingTimeOf(school, p.id);
	}
	return t;
};

const round1 = (x: number) => Math.round(x * 10) / 10;

const schoolsIn = (games: CollegeScheduleGame[]) => {
	const sids = new Set<number>();
	for (const game of games) {
		sids.add(game.homeSid);
		sids.add(game.awaySid);
	}
	return sids;
};

const rostersOf = async (sids: Set<number>) => {
	const rosters = new Map<number, Player[]>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		const sid = p.school?.sid;
		if (sid !== undefined && sids.has(sid)) {
			const list = rosters.get(sid) ?? [];
			list.push(p);
			rosters.set(sid, list);
		}
	}
	return rosters;
};

export const schoolSeasonsOf = async (sids: Set<number>) => {
	const season = g.get("season");
	const schoolSeasons = new Map<number, SchoolSeason>();
	for (const sid of sids) {
		const ss = await idb.cache.schoolSeasons.get(schoolSeasonRid(season, sid));
		if (ss) {
			schoolSeasons.set(sid, ss);
		}
	}
	return schoolSeasons;
};

// The schools in these games as GameSim takes them, by sid.
export const loadSchools = async (
	games: CollegeScheduleGame[],
	rosters?: Map<number, Player[]>,
	schoolSeasons?: Map<number, SchoolSeason>,
) => {
	const sids = schoolsIn(games);
	rosters ??= await rostersOf(sids);
	schoolSeasons ??= await schoolSeasonsOf(sids);
	const loaded = new Map<number, unknown>();
	for (const sid of sids) {
		loaded.set(
			sid,
			await loadSchool(sid, rosters.get(sid) ?? [], schoolSeasons.get(sid)),
		);
	}
	return loaded;
};

export const toPlay = (
	game: CollegeScheduleGame,
	loaded: Map<number, unknown>,
): CollegeGameToPlay => ({
	gid: game.gid,
	day: game.day,
	neutralSite: game.neutralSite,
	teams: [loaded.get(game.homeSid), loaded.get(game.awaySid)],
});

// How much of a game is kept (League Settings, collegeGameDetail): full
// detail for the postseason and any game a human's school plays in.
export const gameDetail = (
	game: Pick<CollegeScheduleGame, "kind" | "homeSid" | "awaySid">,
) => {
	const detail = g.get("collegeGameDetail") ?? "full";
	if (detail === "full" || (game.kind !== "reg" && game.kind !== "conf")) {
		return "full";
	}
	const userSids = g.get("collegeUserSids") ?? [];
	if (userSids.includes(game.homeSid) || userSids.includes(game.awaySid)) {
		return "full";
	}
	return detail;
};

// Plays these college games (all on one college day, each school once) and
// saves everything: box scores, school records, player stat lines,
// injuries.
export const simCollegeGames = async (schedule: CollegeScheduleGame[]) => {
	if (schedule.length === 0) {
		return;
	}
	const season = g.get("season");

	const playing = schoolsIn(schedule);
	const rosters = await rostersOf(playing);
	const schoolSeasons = await schoolSeasonsOf(playing);

	// Played on the second worker while the pro day was (helper.ts), or
	// here.
	const played = await playedAhead(schedule, schoolSeasons);
	const toPlayHere = schedule.filter((game) => !played.has(game.gid));
	if (toPlayHere.length > 0) {
		const loaded = await loadSchools(toPlayHere, rosters, schoolSeasons);
		const injuryRate = g.get("injuryRate");
		withCollegeRules(() => {
			for (const game of toPlayHere) {
				played.set(
					game.gid,
					playCollegeGame(GameSim as any, toPlay(game, loaded), injuryRate),
				);
			}
		});
	}

	const playersByPid = new Map<number, Player>();
	for (const list of rosters.values()) {
		for (const p of list) {
			playersByPid.set(p.pid, p);
		}
	}
	const touched = new Set<Player>();

	// Health levels (budget.ts), looked up for the schools someone got hurt
	// at.
	const healthLevels = new Map<number, number>();
	const healthLevelOf = async (sid: number) => {
		let level = healthLevels.get(sid);
		if (level === undefined) {
			const s = await idb.cache.schools.get(sid);
			level = s ? await schoolLevelLastThree(s, "health") : DEFAULT_LEVEL;
			healthLevels.set(sid, level);
		}
		return level;
	};

	for (const game of schedule) {
		const result = played.get(game.gid)!;
		const detail = gameDetail(game);
		const box: CollegeBoxTeam[] = [];
		// Every line, slim box score or not (for the feats).
		const lines: CollegeBoxPlayerRow[][] = [];
		for (const t of result.teams) {
			const sid = t.id - SCHOOL_ID_OFFSET;
			const boxRows = new Map<number, CollegeBoxPlayerRow>();
			for (const p of t.players) {
				if ((p.stats[MIN] ?? 0) > 0 || p.gamesRemaining > 0) {
					const row: CollegeBoxPlayerRow = [p.id, p.name, p.pos];
					for (const [i, value] of p.stats.entries()) {
						row.push(i === MIN ? round1(value) : value);
					}
					boxRows.set(p.id, row);
				}
			}
			const team: CollegeBoxTeam = {
				sid,
				pts: t.pts,
				ptsQtrs: t.ptsQtrs,
				stats: t.stats,
			};
			lines.push([...boxRows.values()]);
			if (detail !== "slim") {
				team.players = lines.at(-1);
			}
			box.push(team);

			// Stat lines and injuries.
			for (const p of t.players) {
				const pp = playersByPid.get(p.id);
				if (!pp) {
					continue;
				}
				if (p.newInjury) {
					// The sim only says he got hurt; how badly is drawn here, as
					// for a pro (writePlayerStats), by his school's health level.
					// A new injury on top of an old one keeps the longer.
					const injury = player.injury(await healthLevelOf(sid));
					boxRows.get(p.id)?.push(injury.type);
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
				if ((p.stats[MIN] ?? 0) > 0) {
					const rid = collegeStatsRid(season, p.id);
					const statsRow =
						(await idb.cache.collegeStats.get(rid)) ??
						newCollegeStatsRow(season, p.id, sid);
					statsRow.gp += 1;
					for (const [i, value] of p.stats.entries()) {
						statsRow.stats[i] = (statsRow.stats[i] ?? 0) + value;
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
		if (detail !== "slim" && result.flow) {
			collegeGame.flow = result.flow;
		}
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
			if (ss.stats && ss.oppStats) {
				for (const [i, value] of t.stats.entries()) {
					ss.stats[i] = (ss.stats[i] ?? 0) + value;
				}
				for (const [i, value] of other.stats.entries()) {
					ss.oppStats[i] = (ss.oppStats[i] ?? 0) + value;
				}
				ss.overtimes = (ss.overtimes ?? 0) + result.overtimes;
			}
			if (won) {
				ss.won += 1;
				ss.streak = ss.streak > 0 ? ss.streak + 1 : 1;
			} else {
				ss.lost += 1;
				ss.streak = ss.streak < 0 ? ss.streak - 1 : -1;
			}
			// Head-to-head (the Head-to-Head page).
			const h2h = COLLEGE_POSTSEASON_KINDS.has(game.kind) ? ss.h2hPost : ss.h2h;
			if (h2h) {
				const row = (h2h[other.sid] ??= [0, 0, 0, 0]);
				row[won ? 0 : 1] = (row[won ? 0 : 1] ?? 0) + 1;
				row[2] = (row[2] ?? 0) + t.pts;
				row[3] = (row[3] ?? 0) + other.pts;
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
			// (On the box score too, as a pro game keeps them.)
			t.won = ss.won;
			t.lost = ss.lost;
			// The game's money (budget.ts).
			const school = await idb.cache.schools.get(t.sid);
			if (school) {
				await schoolGameMoney(school, ss, game, isHome);
			}
			await idb.cache.schoolSeasons.put(ss);
		}

		await idb.cache.collegeGames.put(collegeGame);
		await idb.cache.collegeSchedule.delete(game.gid);

		// Statistical feats (feats.ts).
		for (const feat of collegeFeatsOf({
			...collegeGame,
			teams: [
				{ ...home, players: lines[0] },
				{ ...away, players: lines[1] },
			],
		})) {
			await idb.cache.collegeFeats.add(feat);
			await logFeat(feat);
		}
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
	stats: BOX_STATS.map(() => 0),
});
