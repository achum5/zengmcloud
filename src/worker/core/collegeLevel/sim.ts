import { collegeNightsDated } from "./proDays.ts";
import { DEFAULT_PLAY_THROUGH_INJURIES } from "../../../common/constants.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
	type CollegeScheduleGame,
	type School,
	type SchoolSeason,
	pollRanks,
} from "../../../common/collegeTypes.ts";
import type {
	GameAttributesLeague,
	Player,
	TeamStats,
} from "../../../common/types.ts";
import {
	SCHOOL_TID_OFFSET,
	collegeDayDate,
	schoolTid,
	sidOfTid,
} from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { GameSim, player } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { processTeam } from "../game/loadTeams.ts";
import { schoolSeasonNow } from "./read.ts";
import { newSchoolStatsRow } from "./seasonRows.ts";
import { addGameToTeamStatsRow } from "../game/addGameToTeamStatsRow.ts";
import {
	type CollegeGameToPlay,
	type PlayedCollegeGame,
	playCollegeGame,
} from "./simGame.ts";
import { playedAhead } from "./helper.ts";
import { schoolGameMoney, schoolLevelLastThree } from "./budget.ts";
import {
	keepsSchoolSorted,
	playingTimeOf,
	rotationOf,
	sortSchoolRoster,
} from "./lineup.ts";
import { getRosterOrderByPid } from "../team/rosterAutoSort.basketball.ts";
import { collegeFeatsOf } from "./feats.ts";
import { logFeat, notifySchoolNews, userSchoolTids } from "./events.ts";
import { gameSimToBoxScore } from "../game/writeGameStats.ts";
import { beforeLiveResult } from "../game/beforeLiveResult.ts";
import {
	addGameToStatsRow,
	countDoubles,
} from "../player/addGameToStatsRow.ts";
import { collegeStatsRowFor } from "./stats.ts";
import { collegeAdvStats } from "./advStats.ts";
import { addCollegeHeadToHead } from "./headToHead.ts";
import { pickShotSpots } from "../../../common/shotSpots.ts";
import { ratingsAtTipOff } from "../../util/courtRatings.ts";
import { takeReplayLooks } from "../game/replayLooks.ts";
import { siteOfGame } from "./sites.ts";
import {
	collegeReplayKept,
	collegeReplayPlays,
	collegeReplayRules,
} from "./replays.ts";
import type { FrozenRatings } from "../../../common/types.ts";
import { getGameSpread } from "../../../common/getGameSpread.ts";
import {
	type CollegeReelGame,
	cutCollegeReels,
	saveCollegeRecapReels,
} from "./recapReels.ts";
import type { RecapReel } from "../../../common/recapReel.ts";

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
	// Tuned to D1 averages (the October college build, then real 2025-26 D1
	// team and player totals, 12-08): at college talent levels the pro sim
	// fouls too little, blocks half as many shots and assists too many.
	// Threes: a college shooter picks them like a pro who stands where he
	// does among his peers (COLLEGE_THREE_TENDENCY_SHIFT, simGame.ts), then a
	// little more often, for the D1 mix (about 40% of shots from three, the
	// pro sim about 33%). 3.5 here alone pinned every decent shooter at 100%
	// threes; nobody can reach 100% at up to 1.49.
	threePointTendencyFactor: 1.3,
	foulRateFactor: 1.7,
	// Free throws as the pros shoot them, with a floor for weak shooters
	// (COLLEGE_TUNING.ftFloor, simGame.ts). 1.75 here put every man rated
	// 48+ at the 95% cap (Alex 12-08: a 53 FT shooting 97%).
	ftAccuracyFactor: 1,
	orbFactor: 1.1,
	pace: 88,
	// The pro league's own tweaks never carry over.
	twoPointAccuracyFactor: 1.01,
	threePointAccuracyFactor: 1.025,
	turnoverFactor: 0.97,
	stealFactor: 1.1,
	blockFactor: 1.9,
	assistFactor: 0.88,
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

const loadSchool = async (
	sid: number,
	players: Player[],
	ss: SchoolSeason | undefined,
) => {
	// Sorted by BBGM's rule before every game unless its coach set the
	// lineup himself (as a CPU team is, team/checkRosterSizes.ts); the sim
	// starts the first five by rosterOrder and leans on the top of the
	// roster. (These are the cached players: the sort saves what changed.)
	const school = await idb.cache.schools.get(sid);
	await sortSchoolRoster(school);
	return processSchool(sid, school, players, ss);
};

// A school as its next game will see it, written nowhere: the sort its
// roster gets before the game done on copies (as team/rosterAtTipoff.ts does
// for a pro team), for the sportsbook's game props (sportsbook/
// simGameOutcomes.ts).
export const loadSchoolAtTipoff = async (sid: number) => {
	const tid = schoolTid(sid);
	const school = await idb.cache.schools.get(sid);
	let players = await idb.cache.players.indexGetAll("playersByTid", tid);
	if (keepsSchoolSorted(school) && players.length > 0) {
		const rows = await player.formatAll(players, {
			attrs: ["pid", "valueNoPot", "valueNoPotFuzz"],
			ratings: ["pos"],
			season: g.get("season"),
			showNoStats: true,
			showRookies: true,
		});
		const order = getRosterOrderByPid(rows, tid, true);
		players = players.map((p) => {
			const rosterOrder = order.get(p.pid);
			return rosterOrder === undefined || rosterOrder === p.rosterOrder
				? p
				: { ...p, rosterOrder };
		});
	}
	return processSchool(
		sid,
		school,
		players,
		await schoolSeasonNow(sid, g.get("season")),
	);
};

const processSchool = async (
	sid: number,
	school: School | undefined,
	players: Player[],
	ss: SchoolSeason | undefined,
) => {
	const sorted = [...players];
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
	// (processTeam sets every non-user team's playing time back to 1: its
	// coach's settings, while he runs it.)
	const byPid = new Map(players.map((p) => [p.pid, p]));
	for (const p of t.player) {
		const p0 = byPid.get(p.id);
		p.ptModifier = p0 ? playingTimeOf(school, p0) : 1;
	}
	return t;
};

const schoolsIn = (games: CollegeScheduleGame[]) => {
	const sids = new Set<number>();
	for (const game of games) {
		sids.add(sidOfTid(game.homeTid));
		sids.add(sidOfTid(game.awayTid));
	}
	return sids;
};

const rostersOf = async (sids: Set<number>) => {
	// Each school's roster: its players by its tid, as a pro team's.
	const rosters = new Map<number, Player[]>();
	for (const sid of sids) {
		rosters.set(
			sid,
			await idb.cache.players.indexGetAll("playersByTid", schoolTid(sid)),
		);
	}
	return rosters;
};

// A school's team stats row this season (made the first time it plays, as
// a pro team's is).
const schoolStatsRowFor = async (
	sid: number,
	season: number,
	playoffs: boolean,
): Promise<TeamStats> => {
	const row = await idb.cache.teamStats.indexGet("teamStatsByPlayoffsTid", [
		playoffs,
		schoolTid(sid),
	]);
	if (row && row.season === season) {
		return row;
	}
	return newSchoolStatsRow(sid, season, playoffs);
};

export const schoolSeasonsOf = async (sids: Set<number>) => {
	const season = g.get("season");
	const schoolSeasons = new Map<number, SchoolSeason>();
	for (const sid of sids) {
		const ss = await schoolSeasonNow(sid, season);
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
	// With every play kept (recapReels.ts).
	playByPlay?: boolean,
): CollegeGameToPlay => ({
	gid: game.gid,
	day: game.day,
	neutralSite: game.neutralSite,
	teams: [
		loaded.get(sidOfTid(game.homeTid)),
		loaded.get(sidOfTid(game.awayTid)),
	],
	...(playByPlay ? { playByPlay: true as const } : {}),
});

// Points the home side was expected to win by, from the two sides' ratings
// going in, by the college rules (as a pro game's pregame spread is - play.ts).
const collegeSpread = (result: PlayedCollegeGame) =>
	getGameSpread({
		ovr0: result.team[0].ovr,
		ovr1: result.team[1].ovr,
		homeCourtAdvantage: COLLEGE_RULES.homeCourtAdvantage!,
		neutralSite: !!result.neutralSite,
		numPeriods: COLLEGE_RULES.numPeriods!,
		quarterLength: COLLEGE_RULES.quarterLength!,
	});

// How much of a game is kept (League Settings, collegeGameDetail): full
// detail for the postseason and any game a human's school plays in.
export const gameDetail = (
	game: Pick<CollegeScheduleGame, "kind" | "homeTid" | "awayTid">,
) => {
	const detail = g.get("collegeGameDetail") ?? "full";
	if (detail === "full" || (game.kind !== "reg" && game.kind !== "conf")) {
		return "full";
	}
	// (The schools coached here, and the one this device follows.)
	const userSids = [...(g.get("collegeUserSids") ?? [])];
	const followSid = g.get("followSid");
	if (followSid !== undefined) {
		userSids.push(followSid);
	}
	if (
		userSids.includes(sidOfTid(game.homeTid)) ||
		userSids.includes(sidOfTid(game.awayTid))
	) {
		return "full";
	}
	return detail;
};

// Plays these college games (all on one college day, each school once) and
// saves everything: box scores, school records, player stat lines,
// injuries. `live`: the game among them being watched (live.ts), played
// here with every play kept, and saved with its replay as a pro live game's
// is (play.ts saveReplay). Its play-by-play comes back. `reels`: the night's
// games for its recap video (recapReels.ts collegeReelPicks), played with
// every play kept and cut to their recap plays.
export const simCollegeGames = async (
	schedule: CollegeScheduleGame[],
	live?: number,
	reels?: ReadonlySet<number>,
	// A shared league's sim-day fence slice these games were claimed in
	// (CollegeGame.fenceDay).
	fenceDay?: number,
): Promise<unknown[] | undefined> => {
	if (schedule.length === 0) {
		return;
	}
	const season = g.get("season");

	const playing = schoolsIn(schedule);
	const rosters = await rostersOf(playing);
	const schoolSeasons = await schoolSeasonsOf(playing);

	// The games Auto-Save Replays keeps (replays.ts), played with every
	// play kept like the recap video's.
	const replayRules = collegeReplayRules();
	const withReplay = new Set(
		schedule
			.filter((game) => collegeReplayPlays(replayRules, game))
			.map((game) => game.gid),
	);
	const keepsPlays = (gid: number) =>
		gid === live || !!reels?.has(gid) || withReplay.has(gid);

	// Played on the second worker while the pro day was (helper.ts), or
	// here.
	const played = await playedAhead(schedule, schoolSeasons);
	if (live !== undefined) {
		played.delete(live);
	}
	// (One for the recap video or a replay sent off before it was picked -
	// its plays not kept: played again here.)
	for (const [gid, result] of played) {
		if (keepsPlays(gid) && result.playByPlay === undefined) {
			played.delete(gid);
		}
	}
	const toPlayHere = schedule.filter((game) => !played.has(game.gid));
	if (toPlayHere.length > 0) {
		const loaded = await loadSchools(toPlayHere, rosters, schoolSeasons);
		const injuryRate = g.get("injuryRate");
		withCollegeRules(() => {
			for (const game of toPlayHere) {
				played.set(
					game.gid,
					playCollegeGame(
						GameSim as any,
						toPlay(game, loaded),
						injuryRate,
						keepsPlays(game.gid),
					),
				);
			}
		});
	}

	// The games with every play kept (the watched one, the recap video's,
	// Auto-Save Replays'):
	// where every shot was taken from, on its line, and each man's 3D
	// ratings at tip-off (before his injuries are written), as for a pro
	// game's (play.ts cbSaveResults).
	const liveResult = live === undefined ? undefined : played.get(live);
	const withPlays = schedule.flatMap((game) => {
		const result = played.get(game.gid);
		return result?.playByPlay !== undefined && keepsPlays(game.gid)
			? [{ game, result }]
			: [];
	});
	for (const { result } of withPlays) {
		pickShotSpots(result.playByPlay!, result.gid);
	}
	let tipOffs = new Map<number, FrozenRatings>();
	if (withPlays.length > 0) {
		try {
			tipOffs = await ratingsAtTipOff(
				withPlays.map(({ result }) => ({
					gid: result.gid,
					pids: result.team.flatMap((t) => t.player.map((p) => p.id)),
				})),
				season,
			);
		} catch (error) {
			console.error("Failed to read the 3D ratings at tip-off", error);
		}
	}

	// The night's recap video's games: cut to their recap plays now, while
	// their plays are at hand (recapReels.ts), the rest let go.
	let cut = new Map<number, RecapReel>();
	if (reels) {
		try {
			cut = await cutCollegeReels(
				withPlays
					.filter(({ game }) => reels.has(game.gid))
					.map(({ game, result }): CollegeReelGame => ({
						game,
						result,
						spread: collegeSpread(result),
					})),
			);
		} catch (error) {
			console.error("Failed to cut the recap plays", error);
		}
	}

	// The watched game: what a pro game's does before its result is written
	// (game/beforeLiveResult.ts).
	if (liveResult) {
		await beforeLiveResult(liveResult.gid, [liveResult]);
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

	// Your school's injured and healed, as a pro team's (game/play.ts).
	const mine = userSchoolTids();
	const injuryTexts: string[] = [];
	const healedTexts: string[] = [];
	const playerLink = (pp: {
		pid: number;
		firstName: string;
		lastName: string;
	}) =>
		`<a href="${helpers.leagueUrl(["player", pp.pid])}">${pp.firstName} ${pp.lastName}</a>`;

	for (const game of schedule) {
		const result = played.get(game.gid)!;
		// (Every line for the recap video's: its cards and court show them.)
		const detail =
			game.gid === live || cut.has(game.gid) ? "full" : gameDetail(game);
		const [home, away] = result.team;

		// Injuries and stat lines.
		for (const t of result.team) {
			const sid = t.id - SCHOOL_ID_OFFSET;
			for (const p of t.player) {
				const pp = playersByPid.get(p.id);
				if (!pp) {
					continue;
				}
				if (p.newInjury) {
					// The sim only says he got hurt; how badly is drawn here, as
					// for a pro (writePlayerStats), by his school's health level.
					// A new injury on top of an old one keeps the longer. The box
					// score shows it as a pro's does.
					const injury = player.injury(await healthLevelOf(sid));
					p.injury = {
						type: injury.type,
						gamesRemaining: injury.gamesRemaining,
						newThisGame: true,
					};
					if (injury.gamesRemaining > pp.injury.gamesRemaining) {
						pp.injury = injury;
					}
					if (mine.has(t.id) && injury.gamesRemaining > 0) {
						injuryTexts.push(
							`${pp.ratings.at(-1)?.pos ?? ""} ${playerLink(pp)} - ${injury.type}, ${injury.gamesRemaining} ${injury.gamesRemaining === 1 ? "game" : "games"}`,
						);
					}
					touched.add(pp);
				} else if (pp.injury.gamesRemaining > 0) {
					pp.injury.gamesRemaining -= 1;
					if (pp.injury.gamesRemaining <= 0) {
						pp.injury = { type: "Healthy", gamesRemaining: 0 };
						if (mine.has(t.id)) {
							healedTexts.push(
								`${pp.ratings.at(-1)?.pos ?? ""} ${playerLink(pp)}`,
							);
						}
					}
					touched.add(pp);
				}
				// His line, into his own stats as a pro's goes (the pro
				// writer's math): his school's row, the postseason's apart.
				countDoubles(p, t);
				addGameToStatsRow(
					collegeStatsRowFor(
						pp,
						season,
						t.id,
						COLLEGE_POSTSEASON_KINDS.has(game.kind),
					),
					p,
					t,
					game.gid,
				);
				touched.add(pp);
			}
		}

		// The two schools' records. (A game on a neutral floor: its site's
		// crowd - sites.ts.)
		const site = await siteOfGame(game);
		let att = site?.crowd?.att ?? 0;
		const records: {
			won: number;
			lost: number;
			wonConf?: number;
			lostConf?: number;
		}[] = [];
		for (const [t, other, isHome] of [
			[home, away, true],
			[away, home, false],
		] as const) {
			const sid = t.id - SCHOOL_ID_OFFSET;
			const ss = schoolSeasons.get(sid);
			if (!ss) {
				records.push({ won: t.won, lost: t.lost });
				continue;
			}
			const pts = t.stat.pts;
			const oppPts = other.stat.pts;
			const won = pts > oppPts;
			// The school's team stats, as a pro team's (writeTeamStats.ts):
			// the postseason's in the playoffs row.
			const statsRow = await schoolStatsRowFor(
				sid,
				season,
				COLLEGE_POSTSEASON_KINDS.has(game.kind),
			);
			addGameToTeamStatsRow(statsRow, t.stat, other.stat);
			await idb.cache.teamStats.put(statsRow);
			if (won) {
				ss.won += 1;
				ss.streak = ss.streak > 0 ? ss.streak + 1 : 1;
			} else {
				ss.lost += 1;
				ss.streak = ss.streak < 0 ? ss.streak - 1 : -1;
			}
			if (ss.lastTen.length === 10) {
				ss.lastTen.pop();
			}
			ss.lastTen.unshift(won ? 1 : 0);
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
			records.push({
				won: ss.won,
				lost: ss.lost,
				wonConf: ss.wonConf,
				lostConf: ss.lostConf,
			});
			// The game's money (budget.ts), and the crowd at a home game.
			const school = await idb.cache.schools.get(sid);
			if (school) {
				const gateAtt = await schoolGameMoney(school, ss, game, isHome);
				if (gateAtt !== undefined) {
					att = gateAtt;
				}
			}
			await idb.cache.teamSeasons.put(ss as any);
		}

		// The box score, written as a pro game's (writeGameStats.ts).
		const { gameStats } = await gameSimToBoxScore(result as any, att);
		const collegeGame = gameStats as CollegeGame;
		collegeGame.kind = game.kind;
		collegeGame.day = game.day;
		if (fenceDay !== undefined) {
			collegeGame.fenceDay = fenceDay;
		}
		if (site) {
			collegeGame.site = site;
		}
		collegeGame.numPeriods = COLLEGE_RULES.numPeriods;
		// (Its date when the pros are on the real calendar: otherwise it
		// shows as the pro day it's played with - proDays.ts.)
		if (collegeNightsDated(season)) {
			collegeGame.date = collegeDayDate(season, game.day);
		}
		// The pro writer goes by the pro phase: a college game is a playoff
		// game by its own kind, and each side shows its record after it.
		delete collegeGame.numGamesToWinSeries;
		if (COLLEGE_POSTSEASON_KINDS.has(game.kind)) {
			collegeGame.playoffs = true;
		} else {
			delete collegeGame.playoffs;
		}
		// Each side's Top 25 rank going in (the latest poll's) and conference
		// record after it, kept on the game: the box score, game logs and
		// schedules show them as they were (common/collegeTypes.ts pollRanks).
		const ranks = pollRanks(g.get("schoolPolls"), season);
		for (const [i, t] of collegeGame.teams.entries()) {
			delete t.playoffs;
			t.won = records[i]!.won;
			t.lost = records[i]!.lost;
			if (records[i]!.wonConf !== undefined) {
				t.wonConf = records[i]!.wonConf;
				t.lostConf = records[i]!.lostConf;
			}
			const rank = ranks.get(sidOfTid(t.tid));
			if (rank !== undefined) {
				t.rank = rank;
			}
		}
		// Every line goes into the feats, slim box score or not.
		const feats = collegeFeatsOf(collegeGame);
		// Auto-Save Replays' (replays.ts): its box score whole, as the
		// watched game's.
		const keepReplay =
			result !== liveResult &&
			withReplay.has(game.gid) &&
			collegeReplayKept(replayRules, game, {
				feats: feats.length,
				clutchPlays: result.clutchPlays.length,
			});
		if (detail === "slim" && !keepReplay) {
			for (const t of collegeGame.teams) {
				t.players = [];
			}
			for (const key of [
				"shifts",
				"shiftSecs",
				"onFloor",
				"stints",
				"scoring",
				"scorers",
				"periodEnds",
				"flow",
				"clutchPlays",
			] as const) {
				delete collegeGame[key];
			}
		}

		await idb.cache.games.put(collegeGame);
		await idb.cache.schedule.delete(game.gid);
		// The watched game's replay, stamped live, and Auto-Save Replays'
		// (play.ts saveReplay).
		if (
			result.playByPlay !== undefined &&
			(result === liveResult || keepReplay)
		) {
			const tipOff = tipOffs.get(result.gid);
			try {
				await idb.cache.liveGamePlayByPlay.put({
					gid: result.gid,
					season,
					playByPlay: result.playByPlay,
					looks: await takeReplayLooks(
						result.team.map((t) => t.id),
						result.team.flatMap((t) => t.player.map((p) => p.id)),
						site,
					),
					...(result === liveResult ? { liveAt: Date.now() } : {}),
					...(tipOff ? { ratings: tipOff } : {}),
				});
			} catch (error) {
				console.error("Failed to save game play-by-play", error);
			}
		}
		// The two schools' head-to-head, as a pro game's.
		await addCollegeHeadToHead(collegeGame);

		// Statistical feats (feats.ts).
		for (const feat of feats) {
			await idb.cache.collegeFeats.add(feat);
			await logFeat(feat);
		}
	}

	// Their advanced stats (PER and the rest), as a pro's after his games:
	// worked out over everyone playing this season, written for them.
	// (Tonight's players as changed here, everyone else as cached.)
	const touchedByPid = new Map([...touched].map((p) => [p.pid, p]));
	await collegeAdvStats(
		season,
		(
			await idb.cache.players.indexGetAll("playersByTid", [
				SCHOOL_TID_OFFSET,
				Infinity,
			])
		).map((p) => touchedByPid.get(p.pid) ?? p),
		new Set(touchedByPid.keys()),
	);

	for (const p of touched) {
		await idb.cache.players.put(p);
	}

	// The recap video's games, their box scores saved. Best-effort, as a pro
	// night's are (play.ts).
	try {
		await saveCollegeRecapReels(
			[...cut].map(([gid, reel]) => ({
				gid,
				day: played.get(gid)!.day,
				reel,
				...(tipOffs.has(gid) ? { ratings: tipOffs.get(gid)! } : {}),
			})),
		);
	} catch (error) {
		console.error("Failed to save recap plays", error);
	}

	if (injuryTexts.length > 0) {
		notifySchoolNews(injuryTexts.join("<br>"), "injuredList");
	}
	if (healedTexts.length > 0) {
		notifySchoolNews(healedTexts.join("<br>"), "healedList");
	}

	return liveResult?.playByPlay;
};
