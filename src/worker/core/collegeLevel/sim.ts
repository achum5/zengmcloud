import { collegeNightsDated } from "./proDays.ts";
import {
	COLLEGE_POSTSEASON_KINDS,
	type CollegeGame,
	type CollegeScheduleGame,
	type SchoolSeason,
	pollRanks,
} from "../../../common/collegeTypes.ts";
import type { Conditions, GameResults } from "../../../common/types.ts";
import {
	SCHOOL_TID_OFFSET,
	collegeDayDate,
	sidOfTid,
} from "../../../common/college.ts";
import { idb } from "../../db/index.ts";
import { g, logEvent } from "../../util/index.ts";
import { getGameSim, team } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import loadTeams from "../game/loadTeams.ts";
import { schoolSeasonNow } from "./read.ts";
import {
	type CollegeGameToPlay,
	type PlayedCollegeGame,
	playCollegeGame,
} from "./simGame.ts";
import { playedAhead } from "./helper.ts";
import { numberSchoolRosters } from "./players.ts";
import { schoolGameMoney, schoolLevelLastThree } from "./budget.ts";
import { collegeFeatLevel } from "./feats.ts";
import { userSchoolTids } from "./shownSchool.ts";
import {
	collegeNewInjuryDays,
	noteCollegeHurtOneGameOrLess,
} from "./injuryDays.ts";
import writeGameStats from "../game/writeGameStats.ts";
import writePlayerStats from "../game/writePlayerStats.ts";
import writeTeamStats from "../game/writeTeamStats.ts";
import type { ResultsLeague } from "../game/resultsLeague.ts";
import { beforeLiveResult } from "../game/beforeLiveResult.ts";
import { advStats } from "../../util/advStats.ts";
import { COLLEGE_RULES, withCollegeRules } from "./rules.ts";
import { collegeBracketMatchup } from "./headToHead.ts";
import { pickShotSpots } from "../../../common/shotSpots.ts";
import { ratingsAtTipOff } from "../../util/courtRatings.ts";
import { takeReplayLooks } from "../game/replayLooks.ts";
import { siteOfGame } from "./sites.ts";
import {
	collegeReplayKept,
	collegeReplayPlays,
	collegeReplayRules,
	collegeStoryRules,
	type CollegeReplayRules,
} from "./replays.ts";
import {
	gameProspectRank,
	prospectSchoolRanks,
	prospectsKept,
} from "./prospects.ts";
import type { FrozenRatings, RecapReelRow } from "../../../common/types.ts";
import { getGameSpread } from "../../../common/getGameSpread.ts";
import {
	type CollegeReelGame,
	collegeReelOf,
	cutCollegeReels,
	saveCollegeRecapReels,
} from "./recapReels.ts";
import {
	cutScoutTapes,
	saveScoutTapes,
	scoutedGame,
	scoutWants,
} from "./scouting.ts";
import { keepStories } from "../game/gameStories.ts";
import type { RecapReel } from "../../../common/recapReel.ts";
import { inCollegeHistory } from "../../util/collegeHistoryMode.ts";

// College games run on the pro game engine. The college rules are swapped in
// around each batch of sims and swapped back before anything else can run
// (the sims are synchronous), so a pro game never sees them.

// GameSim's team ids for schools, far from any pro tid, so nothing in the
// sim can mistake a school for the user's pro team.
export const SCHOOL_ID_OFFSET = SCHOOL_TID_OFFSET;

// The college game's rules (rules.ts), kept importable from here.
export { COLLEGE_RULES, withCollegeRules };

const schoolsIn = (games: CollegeScheduleGame[]) => {
	const sids = new Set<number>();
	for (const game of games) {
		sids.add(sidOfTid(game.homeTid));
		sids.add(sidOfTid(game.awayTid));
	}
	return sids;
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

// The schools in these games as GameSim takes them, by sid, made as BBGM
// makes the teams for a day's games (game/play.ts): its roster check first
// (team/checkRosterSizes.ts: within the limits, and sorted - a coached
// school's only if he keeps it sorted, and a computer school's not in its
// postseason, as BBGM leaves a CPU team's alone in the playoffs), then
// game/loadTeams.ts, each school's game a playoff game if it's a postseason
// one.
export const loadSchools = async (games: CollegeScheduleGame[]) => {
	const postseason = new Map<number, boolean>();
	for (const game of games) {
		const playoffs = COLLEGE_POSTSEASON_KINDS.has(game.kind);
		postseason.set(game.homeTid, playoffs);
		postseason.set(game.awayTid, playoffs);
	}
	const tids = [...postseason.keys()];
	await team.checkRosterSizes("user", { only: tids });
	await team.checkRosterSizes("other", {
		only: tids.filter((tid) => !postseason.get(tid)),
	});
	// (Each in his number: see players.ts numberSchoolRosters.)
	await numberSchoolRosters(tids);
	const teams = await loadTeams(tids, {} as Conditions, (tid) =>
		postseason.get(tid)!,
	);
	return new Map<number, unknown>(
		tids.map((tid) => [sidOfTid(tid), teams[tid]]),
	);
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
	// (College History's seasons: slim, nobody's watching them.)
	const detail = inCollegeHistory()
		? "slim"
		: (g.get("collegeGameDetail") ?? "full");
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

// What a game's box score step leaves for after its save: its site,
// whether Auto-Save Replays keeps it.
type NightGame = {
	site: Awaited<ReturnType<typeof siteOfGame>>;
	keepReplay: boolean;
	keepStory: boolean;
};

// THE COLLEGE LEAGUE, as BBGM's writers save its games (game/
// resultsLeague.ts): a game's kind makes it a postseason (playoff) game or a
// conference game, a record counts every game (as real college records do),
// its user's teams are the schools coached or followed here, a school's
// money and health spending are its own (budget.ts), its injuries stay out
// of the news log (Alex 12-08: college headlines are feats and awards), its
// feats are BBGM's with its season, postseason games and schools (feats.ts),
// and its tournaments are its own brackets.
const collegeLeague = (
	byGid: Map<number, CollegeScheduleGame>,
	nights: Map<number, NightGame>,
	{
		season,
		live,
		shown,
		replayRules,
		withReplay,
		storyRules,
		withStory,
		prospectRanks,
		fenceDay,
	}: {
		season: number;
		live: number | undefined;
		// The games with plays kept, for the recap video or a prospect's tape.
		shown: ReadonlySet<number>;
		replayRules: CollegeReplayRules;
		withReplay: Set<number>;
		// (Auto-Save Stories', not on the recap video.)
		storyRules: CollegeReplayRules;
		withStory: Set<number>;
		prospectRanks: ReadonlyMap<number, number> | undefined;
		fenceDay: number | undefined;
	},
): ResultsLeague => {
	const gameOf = (result: GameResults) => byGid.get(result.gid)!;
	const sites = new Map<number, ReturnType<typeof siteOfGame>>();
	const siteOf = (game: CollegeScheduleGame) => {
		let site = sites.get(game.gid);
		if (!site) {
			site = siteOfGame(game);
			sites.set(game.gid, site);
		}
		return site;
	};
	const healthLevels = new Map<number, number>();
	const featLevels = new Map<number, ReturnType<typeof collegeFeatLevel>>();
	// Each side's Top 25 rank going in (the latest poll's).
	const ranks = pollRanks(g.get("schoolPolls"), season);

	return {
		playoffs: (result) => COLLEGE_POSTSEASON_KINDS.has(gameOf(result).kind),
		playoffsInRecord: true,
		confGame: (result) => gameOf(result).kind === "conf",
		userTids: userSchoolTids(),
		healthLevel: async (tid) => {
			let level = healthLevels.get(tid);
			if (level === undefined) {
				const s = await idb.cache.schools.get(sidOfTid(tid));
				level = s ? await schoolLevelLastThree(s, "health") : DEFAULT_LEVEL;
				healthLevels.set(tid, level);
			}
			return level;
		},
		injuryNews: false,
		injuryDays: (tid, gamesRemaining, result) =>
			collegeNewInjuryDays(tid, gamesRemaining, gameOf(result).day),
		feats: true,
		featLevel: (result) => {
			let level = featLevels.get(result.gid);
			if (!level) {
				level = collegeFeatLevel(season, gameOf(result).kind);
				featLevels.set(result.gid, level);
			}
			return level;
		},
		statsInValue: false,
		clutchPlayNews: false,
		money: async ({ result, t1, teamSeason }) => {
			const game = gameOf(result);
			const school = await idb.cache.schools.get(sidOfTid(result.team[t1].id));
			const gate = school
				? await schoolGameMoney(
						school,
						teamSeason as unknown as SchoolSeason,
						game,
						t1 === 0,
					)
				: undefined;
			// (A game on a neutral floor: its site's crowd - sites.ts.)
			return gate ?? (await siteOf(game))?.crowd?.att ?? 0;
		},
		bracketMatchup: (game) => collegeBracketMatchup(game as CollegeGame),
		boxScore: async (game, result) => {
			const scheduled = gameOf(result);
			const collegeGame = game as CollegeGame;
			collegeGame.kind = scheduled.kind;
			collegeGame.day = scheduled.day;
			if (fenceDay !== undefined) {
				collegeGame.fenceDay = fenceDay;
			}
			const site = await siteOf(scheduled);
			if (site) {
				collegeGame.site = site;
			}
			collegeGame.numPeriods = COLLEGE_RULES.numPeriods;
			// (Its date when the pros are on the real calendar: otherwise it
			// shows as the pro day it's played with - proDays.ts.)
			if (collegeNightsDated(season)) {
				collegeGame.date = collegeDayDate(season, scheduled.day);
			}
			// Each side's Top 25 rank going in and conference record after
			// it, kept on the game: the box score, game logs and schedules
			// show them as they were (common/collegeTypes.ts pollRanks).
			for (const t of collegeGame.teams) {
				const ss = await schoolSeasonNow(sidOfTid(t.tid), season);
				if (ss) {
					t.wonConf = ss.wonConf;
					t.lostConf = ss.lostConf;
				}
				const rank = ranks.get(sidOfTid(t.tid));
				if (rank !== undefined) {
					t.rank = rank;
				}
			}
			// Its schools' best prospect's place, for Save Old Box Scores' and
			// Auto-Save Replays' top prospects' games (prospects.ts).
			if (prospectRanks) {
				const rank = gameProspectRank(prospectRanks, scheduled);
				if (rank !== undefined) {
					collegeGame.prospectRank = rank;
				}
			}
			// Auto-Save Replays' (replays.ts): its box score whole, as the
			// watched game's. (Every line was checked for feats, slim box
			// score or not: writePlayerStats, before this.)
			const drama = {
				feats: collegeGame.teams.some((t) => t.playerFeat) ? 1 : 0,
				clutchPlays: result.clutchPlays.length,
			};
			const keepReplay =
				scheduled.gid !== live &&
				withReplay.has(scheduled.gid) &&
				collegeReplayKept(replayRules, scheduled, drama);
			const keepStory =
				withStory.has(scheduled.gid) &&
				collegeReplayKept(storyRules, scheduled, drama);
			// (Every line for the recap video's and a prospect's tape: their
			// cards and court show them.)
			const detail =
				scheduled.gid === live || shown.has(scheduled.gid)
					? "full"
					: gameDetail(scheduled);
			if (detail === "slim" && !keepReplay && !keepStory) {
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
			nights.set(scheduled.gid, { site, keepReplay, keepStory });
		},
	};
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
	const schoolSeasons = await schoolSeasonsOf(playing);

	// The games Auto-Save Replays keeps (replays.ts), played with every
	// play kept like the recap video's.
	const replayRules = await collegeReplayRules(schedule[0]!.day);
	const prospectRanks = prospectsKept()
		? await prospectSchoolRanks(schedule[0]!.day)
		: undefined;
	const withReplay = new Set(
		schedule
			.filter((game) => collegeReplayPlays(replayRules, game))
			.map((game) => game.gid),
	);
	// And the ones whose story Auto-Save Stories keeps.
	const storyRules = await collegeStoryRules(schedule[0]!.day);
	const withStory = new Set(
		schedule
			.filter((game) => collegeReplayPlays(storyRules, game))
			.map((game) => game.gid),
	);
	const keepsPlays = (gid: number) =>
		gid === live ||
		!!reels?.has(gid) ||
		withReplay.has(gid) ||
		withStory.has(gid);
	// The draft prospects' games, for their scouting reports' tapes
	// (scouting.ts): played with every play kept too, but only their own plays
	// ever looked at.
	const scouting = await scoutWants(schedule[0]!.day);
	const scouted = new Set(
		schedule
			.filter((game) => scoutedGame(scouting, game))
			.map((game) => game.gid),
	);

	// Played on the second worker while the pro day was (helper.ts), or
	// here.
	const played = await playedAhead(schedule, schoolSeasons);
	if (live !== undefined) {
		played.delete(live);
	}
	// (One for the recap video or a replay sent off before it was picked -
	// its plays not kept: played again here.)
	for (const [gid, result] of played) {
		if (
			(keepsPlays(gid) || scouted.has(gid)) &&
			result.playByPlay === undefined
		) {
			played.delete(gid);
		}
	}
	const toPlayHere = schedule.filter((game) => !played.has(game.gid));
	if (toPlayHere.length > 0) {
		const loaded = await loadSchools(toPlayHere);
		const injuryRate = g.get("injuryRate");
		withCollegeRules(() => {
			for (const game of toPlayHere) {
				played.set(
					game.gid,
					playCollegeGame(
						getGameSim(true) as any,
						toPlay(game, loaded),
						injuryRate,
						keepsPlays(game.gid) || scouted.has(game.gid),
					),
				);
			}
		});
	}

	// The games with every play kept (the watched one, the recap video's,
	// Auto-Save Replays'):
	// each man's 3D ratings at tip-off (before his injuries are written) and,
	// by them, where every shot was taken from, on its line - as for a pro
	// game's (play.ts cbSaveResults).
	const liveResult = live === undefined ? undefined : played.get(live);
	const withPlays = schedule.flatMap((game) => {
		const result = played.get(game.gid);
		return result?.playByPlay !== undefined && keepsPlays(game.gid)
			? [{ game, result }]
			: [];
	});
	const withTape = schedule.flatMap((game) => {
		const result = played.get(game.gid);
		return result?.playByPlay !== undefined && scouted.has(game.gid)
			? [{ game, result }]
			: [];
	});
	let tipOffs = new Map<number, FrozenRatings>();
	if (withPlays.length + withTape.length > 0) {
		try {
			tipOffs = await ratingsAtTipOff(
				[...new Set([...withPlays, ...withTape].map((x) => x.result))].map(
					(result) => ({
						gid: result.gid,
						pids: result.team.flatMap((t) => t.player.map((p) => p.id)),
					}),
				),
				season,
			);
		} catch (error) {
			console.error("Failed to read the 3D ratings at tip-off", error);
		}
	}
	for (const { result } of withPlays) {
		pickShotSpots(result.playByPlay!, result.gid, {
			ratings: tipOffs.get(result.gid),
		});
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

	// The prospects' tapes (scouting.ts): cut the same way, before the box
	// scores are saved.
	let scout: Awaited<ReturnType<typeof cutScoutTapes>> = {
		tapes: new Map(),
		pushed: [],
	};
	if (withTape.length > 0) {
		try {
			scout = await cutScoutTapes(withTape, scouting, {
				ranks: pollRanks(g.get("schoolPolls"), season),
				sidOf: sidOfTid,
				ratingsOf: (gid) => tipOffs.get(gid),
			});
		} catch (error) {
			console.error("Failed to cut the prospects' tapes", error);
		}
	}

	// The watched game: what a pro game's does before its result is written
	// (game/beforeLiveResult.ts).
	if (liveResult) {
		liveResult.shownLive = true;
		await beforeLiveResult(liveResult.gid, [liveResult]);
	}

	// THE NIGHT'S RESULTS, SAVED BY BBGM'S WRITERS as a pro day's are
	// (play.ts cbSaveResults), for the college league (collegeLeague above):
	// each line into its stats row, injuries with their history and, for a
	// long one, the ratings it costs, the schools' records, team stats and
	// money, the box scores and head-to-heads.
	const byGid = new Map(schedule.map((game) => [game.gid, game]));
	const results = schedule.map((game) => played.get(game.gid)!);
	const nights = new Map<number, NightGame>();
	const league = collegeLeague(byGid, nights, {
		season,
		live,
		shown: new Set([...cut.keys(), ...scout.tapes.keys()]),
		replayRules,
		withReplay,
		storyRules,
		withStory: withStory.difference(cut),
		prospectRanks,
		fenceDay,
	});
	// (Before the box scores, so each line's injury is in it.)
	const { injuryTexts, pidsInjuredOneGameOrLess, stopPlay } =
		await writePlayerStats(results, {}, league);
	for (const result of results) {
		const att = await writeTeamStats(result, league);
		await writeGameStats(result, att, {}, league);
		await idb.cache.schedule.delete(result.gid);

		const night = nights.get(result.gid)!;
		// The watched game's replay, stamped live, and Auto-Save Replays'
		// (play.ts saveReplay).
		if (
			result.playByPlay !== undefined &&
			(result === liveResult || night.keepReplay)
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
						night.site,
					),
					...(result === liveResult ? { liveAt: Date.now() } : {}),
					...(tipOff ? { ratings: tipOff } : {}),
				});
			} catch (error) {
				console.error("Failed to save game play-by-play", error);
			}
		}
	}

	// Injuries count down at the end of the pro day these nights go with, as
	// every pro's (play.ts countDownDay, injuryDays.ts): days, not games.
	noteCollegeHurtOneGameOrLess(pidsInjuredOneGameOrLess);
	const playedPids = new Set<number>();
	for (const result of results) {
		for (const t of result.team) {
			for (const { id } of t.player) {
				playedPids.add(id);
			}
		}
	}

	// Their advanced stats (PER and the rest), as a pro's after his games
	// (BBGM's advStats): worked out over everyone playing this season,
	// written for tonight's players. (Not in College History's seasons,
	// which nobody looks at from night to night: everyone's are worked out
	// for its awards and when it ends - awards.ts, season.ts collegeSeasonEnd.)
	if (!inCollegeHistory()) {
		await advStats({ college: true, onlyPids: playedPids });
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
	// And the stories of the other games picked (Auto-Save Stories): cut the
	// same way, and put away at once.
	const stories: RecapReelRow[] = [];
	for (const { game, result } of withPlays) {
		if (!nights.get(game.gid)?.keepStory) {
			continue;
		}
		try {
			const reel = collegeReelOf({
				game,
				result,
				spread: collegeSpread(result),
			});
			const ratings = tipOffs.get(game.gid);
			if (reel) {
				stories.push({
					gid: game.gid,
					season,
					day: game.day,
					reel,
					...(ratings ? { ratings } : {}),
				});
			}
		} catch (error) {
			console.error("Failed to cut a game's story", error);
		}
	}
	try {
		await keepStories(stories, { alone: true });
	} catch (error) {
		console.error("Failed to save games' stories", error);
	}
	try {
		await saveScoutTapes(schedule[0]!.day, scout.tapes, scout.pushed);
	} catch (error) {
		console.error("Failed to save the prospects' tapes", error);
	}

	// Your school's injured pop up, as a pro team's (play.ts), on the college
	// side; never in the news log (Alex 12-08). (The healed: with the day's
	// countdown, injuryDays.ts.)
	if (injuryTexts.length > 0) {
		logEvent({
			type: "injuredList",
			text: injuryTexts.join("<br>"),
			showNotification: true,
			persistent: stopPlay,
			saveToDb: false,
			level: "college",
		});
	}

	return liveResult?.playByPlay;
};
