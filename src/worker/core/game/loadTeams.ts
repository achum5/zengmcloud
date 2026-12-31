import type { TeamRotation } from "../../../common/rotation.ts";
import { allStar, player, season, team } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import type {
	Player,
	Conditions,
	PlayThroughPlan,
} from "../../../common/types.ts";
import {
	COMPOSITE_WEIGHTS,
	DEFAULT_PLAY_THROUGH_INJURIES,
	PHASE,
} from "../../../common/constants.ts";
import { playingThroughInjury } from "../../../common/playThroughInjuriesFactor.ts";
import { playThroughDaysTonight } from "./classicDays.ts";
import { smartVanillaOn } from "../realisticFrontOffice/isOn.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { last, assertDefined } from "../../../common/utils.ts";
import {
	ALL_STAR_GAME_TIDS,
	isAllStarTid,
} from "../../../common/specialGames.ts";
import { isSchoolTid } from "../../../common/college.ts";
import { coachesSchool } from "../collegeLevel/coached.ts";
import { withoutPlayedToday } from "./dayClose.ts";

const MAX_NUM_PLAYERS_PACE = 7;

export const SKIP_PLAYER_STATS = new Set(["minAvailable"]);

// Is this a game 6/7 (generalized to other playoff series lengths than 7)
export const isGame6EliminationGameOrGame7 = async (
	playoffs: boolean,
	tid: number,
) => {
	if (!playoffs) {
		return false;
	}

	const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
	if (playoffSeries) {
		if (playoffSeries.currentRound === -1) {
			return true;
		}

		const roundSeries = playoffSeries.series[playoffSeries.currentRound];
		const numGames = g.get("numGamesPlayoffSeries", "current")[
			playoffSeries.currentRound
		];
		if (roundSeries !== undefined && numGames !== undefined) {
			for (const series of roundSeries) {
				if (
					series.away?.tid !== undefined &&
					(tid === series.home.tid || tid === series.away.tid)
				) {
					const numGamesSeries = series.away.won + series.home.won;

					// Game 7?
					if (numGamesSeries === numGames - 1) {
						return true;
					}

					// Elimination game 6?
					if (numGamesSeries === numGames - 2) {
						const eliminationGame =
							series.home.tid === tid
								? series.home.won < series.away.won
								: series.away.won < series.home.won;
						return eliminationGame;
					}
				}
			}
		}
	}

	return false;
};

// Decrease rating by up to 40%
export const getNumConsecutiveGamesGFactor = (
	numConsecutiveGamesG: number,
	playoffs: boolean,
	game6EliminationGameOrGame7: boolean | undefined,
) => {
	const playoffsFactor = playoffs ? (game6EliminationGameOrGame7 ? 4 : 2) : 1;
	return helpers.bound(
		1 - (numConsecutiveGamesG / playoffsFactor) * 0.045,
		0.6,
		1,
	);
};

let playerStats: Record<string, number | number[]>;
let teamStats: Record<string, number | number[]>;

// Only the user's team gets a choice here; every AI team plays the default.
//
// That reads like an oversight - a lever the human can pull and the AI cannot,
// which is exactly the shape of thing worth fixing - so it was measured rather
// than assumed. Half the league was given a regular-season threshold of 4 (a
// star at 90% instead of a healthy bench player), the other half left at 0, and
// the assignment was then swapped so that team quality could not decide the
// answer: eight runs of sixteen simulated seasons, thirty teams. The teams
// playing through injuries won 0.25% more often, with the sign flipping in five
// of the eight. That is nothing. The window is the reason - gamesRemaining has
// to land in 1..4 for the setting to mean anything at all, most injuries are
// longer than that, and when it does apply the risk of reaggravating the injury
// roughly cancels the few games of better play. Leave it alone.
// Whether a user runs this team in its games - its lineup, playing time and
// Play Through Injuries are his: one of his teams (unless he's watching as a
// spectator), or at the college level a school he coaches.
const userRunsTeam = (t: { tid: number; recruiting?: { auto?: boolean } }) =>
	isSchoolTid(t.tid)
		? coachesSchool(t)
		: !g.get("spectator") && g.get("userTids").includes(t.tid);

export const getActualPlayThroughInjuries = (
	t:
		| {
				tid: number;
				playThroughInjuries: [number, number];
				recruiting?: { auto?: boolean };
		  }
		| "default",
) => {
	if (t === "default") {
		return DEFAULT_PLAY_THROUGH_INJURIES;
	}

	if (userRunsTeam(t)) {
		return t.playThroughInjuries;
	}

	return DEFAULT_PLAY_THROUGH_INJURIES;
};

// Every CPU team rests its players in garbage time; a user's team does unless
// he turned it off on its Roster page.
export const getActualRestInGarbageTime = (t: {
	tid: number;
	restInGarbageTime?: boolean;
	recruiting?: { auto?: boolean };
}) => {
	if (userRunsTeam(t)) {
		return t.restInGarbageTime !== false;
	}

	return true;
};

// A CPU team's own call for each of its hurt players, with the smart CPU on
// (smartCpu/playThrough.ts): he plays with this many classic days left or
// fewer, in place of the team's setting - so a star can play hurt while a
// teammate with fewer days sits. None for a user's team, or for a plan made
// for another season or stretch (then the setting, as for any CPU team).
const limitsOfPlan = new WeakMap<
	PlayThroughPlan,
	ReadonlyMap<number, number>
>();
export const getPlayThroughLimits = (
	t:
		| {
				tid: number;
				playThroughPlan?: PlayThroughPlan;
				recruiting?: { auto?: boolean };
		  }
		| "default",
	playoffs: boolean,
): ReadonlyMap<number, number> | undefined => {
	if (t === "default" || !t.playThroughPlan || !smartVanillaOn()) {
		return;
	}
	if (userRunsTeam(t)) {
		return;
	}
	const plan = t.playThroughPlan;
	if (plan.season !== g.get("season") || plan.playoffs !== playoffs) {
		return;
	}
	let limits = limitsOfPlan.get(plan);
	if (!limits) {
		limits = new Map(
			Object.entries(plan.limits).map(([pid, limit]) => [Number(pid), limit]),
		);
		limitsOfPlan.set(plan, limits);
	}
	return limits;
};

const SEASON_STATS_KEYS = bySport({
	baseball: [
		"pa",
		"bb",
		"hbp",
		"sf",
		"h",
		"2b",
		"3b",
		"hr",
		"er",
		"outs",
		"w",
		"l",
		"sv",
		"bs",
		"hld",
		"sb",
	],
	basketball: undefined,
	football: [
		"pssTD",
		"rusTD",
		"recTD",
		"defSk",
		"fmb",
		"defInt",
		"pssInt",
		"krTD",
		"prTD",
		"defFmbFrc",
	],
	hockey: ["shG", "evG", "ppG", "shA", "evA", "ppA"],
} as const);

export const processTeam = async (
	teamInput: {
		tid: number;
		playThroughInjuries: [number, number];
		playThroughInjuryDays?: [number, number];
		playThroughPlan?: PlayThroughPlan;
		depth?: unknown;
		rotation?: TeamRotation;
		restInGarbageTime?: boolean;
		// A school's (collegeLevel): whether its coach has handed it to the
		// computer.
		recruiting?: { auto?: boolean };
		// An exhibition game's: outside any league, so no calendar to count an
		// injury's days by.
		exhibition?: boolean;
	},
	teamSeason: {
		won: number;
		lost: number;
		tied: number;
		otl: number;
		cid: number;
		did: number;
	},
	players: Player[],
	// Whether it's a playoff game for this team: the playoffs phase, or at the
	// college level, which runs on its own calendar beside the pros', a
	// postseason game (a conference tournament's or a national one's).
	playoffs: boolean = g.get("phase") === PHASE.PLAYOFFS,
) => {
	if (!playerStats) {
		playerStats = Object.fromEntries([
			...player.stats.raw
				.filter((key) => !SKIP_PLAYER_STATS.has(key) && !key.startsWith("opp"))
				.map((key) => [key, 0]),

			// Placeholders, replaced with a new array for each player below. Including them here avoids adding new properties to the object, which is slow
			...(player.stats.byPos ?? []).map((key) => [key, []]),
		]);
	}

	if (!teamStats) {
		// Same idea as playerStats above
		teamStats = Object.fromEntries([
			...team.stats.raw
				.filter((key) => !key.startsWith("opp"))
				.map((key) => [key, 0]),

			// ba is still recorded as a player stat for some reason, but not a team stat, so we need to add it here so it gets tracked for the box score correctly
			...(__SPORT === "basketball" ? [["ba", 0]] : []),

			["pts", 0],
			["ptsQtrs", []],
			...(team.stats.byPos ?? [])
				.filter((key) => !key.startsWith("opp"))
				.map((key) => [key, []]),
		]);
	}

	const allStarGame = isAllStarTid(teamInput.tid);

	if (!allStarGame) {
		players.sort((a, b) => a.rosterOrder - b.rosterOrder);
	}

	// Initialize team composite rating object
	const compositeRating: any = {};

	if (__SPORT === "basketball") {
		for (const rating of Object.keys(COMPOSITE_WEIGHTS)) {
			compositeRating[rating] = 0;
		}
	}

	const actualPlayThroughInjuries = getActualPlayThroughInjuries(teamInput);
	// On the NBA calendar, the user's setting in days - the days the slider
	// shows: who plays by the days he has left, and how well prorated by them.
	const byDays = teamInput.exhibition
		? undefined
		: await playThroughDaysTonight(teamInput, playoffs);
	// A CPU team's own call, player by player (smart CPU).
	const limits = getPlayThroughLimits(teamInput, playoffs);

	// Injury-adjusted ovr
	const playersCurrent = players.map((p) => {
		const ratings = last(p.ratings);
		return {
			pid: p.pid,
			injury: p.injury,
			value: p.value,
			ratings: {
				ovr: player.fuzzRating(ratings.ovr, ratings.fuzz),
				ovrs: player.fuzzOvrs(ratings.ovrs, ratings.fuzz),
				pos: ratings.pos,
			},
		};
	});
	const ovr = team.ovr(playersCurrent, {
		accountForInjuredPlayers: {
			numDaysInFuture: 0,
			playThroughInjuries: actualPlayThroughInjuries,
			byDays,
			limits,
		},
		playoffs,
	});

	const t: any = {
		id: teamInput.tid,
		restInGarbageTime: getActualRestInGarbageTime(teamInput),
		pace: 0,
		won: teamSeason.won,
		lost: teamSeason.lost,
		tied: season.hasTies("current") ? teamSeason.tied : undefined,
		otl: g.get("otl", "current") ? teamSeason.otl : undefined,
		cid: teamSeason.cid,
		did: teamSeason.did,
		ovr,
		stat: {},
		player: [],
		synergy: {
			off: 0,
			def: 0,
			reb: 0,
		},
		compositeRating,
		depth: teamInput.depth,
		// The rotation plan, for the sim to follow. See common/rotation.ts.
		rotation: teamInput.rotation,
	};

	const playThroughInjuries = actualPlayThroughInjuries[playoffs ? 1 : 0];

	let game6EliminationGameOrGame7: boolean | undefined;
	const compositeWeights = Object.entries(COMPOSITE_WEIGHTS);

	let seasonStatsByPid;
	if (SEASON_STATS_KEYS !== undefined) {
		// Only look at regular season stats for All-Star Game, in case All-Star Game is in playoffs
		const regularSeason = allStarGame || g.get("phase") < PHASE.PLAYOFFS;
		const rows = await player.formatAll(players, {
			attrs: ["pid"],
			stats: SEASON_STATS_KEYS,
			season: g.get("season"),
			seasonType: regularSeason ? "regularSeason" : "playoffs",
			mergeStats: "totOnly",
		});
		seasonStatsByPid = new Map(rows.map((p) => [p.pid, p.stats]));
	}

	for (const p of players) {
		const { playingThrough, factor: injuryFactor } = playingThroughInjury(
			p.injury,
			limits?.get(p.pid) ?? playThroughInjuries,
			byDays,
		);

		// p.jerseyNumber fallback is for exhibition game players for the current season with no stats
		const jerseyNumber =
			p.stats.length > 0 ? p.stats.at(-1)!.jerseyNumber : p.jerseyNumber;

		const rating = last(p.ratings);
		const playerCompositeRatings: any = {};
		const p2 = {
			id: p.pid,
			pid: p.pid, // for getDepthPlayers, eventually do it all this way
			// trim: a player with no surname (Nene, Pele) would otherwise be
			// stored as "Nene ", and every downstream possessive reads "Nene 's".
			name: `${p.firstName} ${p.lastName}`.trim(),
			age: g.get("season") - p.born.year,
			pos: rating.pos,
			valueNoPot: p.valueNoPot * injuryFactor,
			stat: {} as any,
			compositeRating: playerCompositeRatings,
			skills: rating.skills,
			injury: {
				...p.injury,
				playingThrough,
			},
			injured: p.injury.gamesRemaining > 0 && !playingThrough,
			jerseyNumber,
			ptModifier: p.ptModifier,
			ovrs: rating.ovrs,

			// GameSim state, not stats, so it's not part of the box score
			energy: 1,
		};

		// Reset ptModifier for AI teams. This should not be necessary since it should always be 1, but let's be safe.
		if (!userRunsTeam(teamInput)) {
			p2.ptModifier = 1;
		}
		const seasonStats: Record<string, number> = {};

		// These use the same formulas as the skill definitions in player.skills!
		for (const [k, weightInfo] of compositeWeights) {
			p2.compositeRating[k] =
				player.compositeRating(
					rating,
					weightInfo.ratings,
					weightInfo.weights,
					false,
				) * injuryFactor;

			if (__SPORT === "hockey" && k === "goalkeeping") {
				const numConsecutiveGamesG = p.numConsecutiveGamesG ?? 0;

				if (p.numConsecutiveGamesG !== undefined) {
					(p2 as any).numConsecutiveGamesG = p.numConsecutiveGamesG;
				}

				if (numConsecutiveGamesG > 0) {
					if (playoffs && game6EliminationGameOrGame7 === undefined) {
						game6EliminationGameOrGame7 = await isGame6EliminationGameOrGame7(
							playoffs,
							teamInput.tid,
						);
					}

					p2.compositeRating[k] *= getNumConsecutiveGamesGFactor(
						numConsecutiveGamesG,
						playoffs,
						game6EliminationGameOrGame7,
					);
				}
			}
		}

		if (__SPORT === "basketball") {
			p2.compositeRating.usage = p2.compositeRating.usage ** 1.9;
		}
		if (SEASON_STATS_KEYS !== undefined) {
			const pSeasonStats = seasonStatsByPid!.get(p.pid);
			for (const key of SEASON_STATS_KEYS) {
				seasonStats[key] = pSeasonStats?.[key] ?? 0;
			}
			(p2 as any).seasonStats = seasonStats;
		}
		if (__SPORT === "baseball") {
			(p2 as any).pFatigue = p.pFatigue ?? 0;
		}
		if (__SPORT === "basketball") {
			// Starters will play at least 3 minutes before being subbed out, after that the default here doesn't matter
			(p2 as any).courtTime = -3;
			(p2 as any).benchTime = 0;
		}

		// playerStats is created with Object.fromEntries and contains all properties, so that this spread is fast and produces an object with fast properties. Otherwise, with a lot of stats (like in ZGMB), it's slow to create and the object is slow to use in GameSim
		p2.stat = { ...playerStats };

		if (player.stats.byPos) {
			for (const key of player.stats.byPos) {
				p2.stat[key] = [];
			}
		}

		t.player.push(p2);
	}

	if (__SPORT === "basketball") {
		t.pace = 0;

		let numPlayers = 0;
		for (const p of t.player) {
			if (p.injury.gamesRemaining === 0 || p.injury.playingThrough) {
				numPlayers += 1;
				t.pace += p.compositeRating.pace;

				if (numPlayers >= MAX_NUM_PLAYERS_PACE) {
					break;
				}
			}
		}

		if (numPlayers > 0) {
			t.pace /= numPlayers;
		}
		t.pace = t.pace * 15 + 100; // Scale between 100 and 115

		if (allStarGame) {
			t.pace *= 1.15;
		}
	}

	t.stat = { ...teamStats };
	t.stat.ptsQtrs = __SPORT === "baseball" ? [] : [0];

	if (team.stats.byPos) {
		for (const key of team.stats.byPos) {
			if (!key.startsWith("opp")) {
				t.stat[key] = [];
			}
		}
	}

	return t;
};

/**
 * Load the teams specified by tids into an object of team objects.
 *
 * The team objects contain all the information needed to simulate games. It would be more efficient if it only loaded team data for teams that are actually playing, particularly in the playoffs.
 *
 * @memberOf core.game
 * @param {IDBTransaction} ot An IndexedDB transaction on players and teams.
 * @returns {Promise<Record<number, undefined | ReturnType<typeof processTeam>>>} Resolves to a record of team objects, ordered by tid.
 */
const loadTeams = async (
	tids: number[],
	conditions: Conditions,
	// For college games (schools' tids): whether each school's game is a
	// postseason game (see processTeam).
	playoffsOf?: (tid: number) => boolean,
	// Who already played today (dayClose.ts pidsPlayedOn): a man traded since
	// sits tonight's game out with his new team.
	playedToday?: Set<number>,
) => {
	const teams: Record<
		number,
		undefined | Awaited<ReturnType<typeof processTeam>>
	> = {};
	if (tids.length === 2 && tids.every(isAllStarTid)) {
		// All-Star Game
		await allStar.pick();
		const allStars = await idb.cache.allStars.get(g.get("season"));
		assertDefined(allStars);
		if (!allStars.finalized) {
			await allStar.draftAll();
		}
		if (allStars.dunk && allStars.dunk.winner === undefined) {
			while (true) {
				const type = await allStar.dunkContest.simNextDunkEvent(conditions);
				if (type === "all") {
					break;
				}
			}
		}
		if (allStars.three && allStars.three.winner === undefined) {
			while (true) {
				const type = await allStar.threeContest.simNextThreeEvent(conditions);
				if (type === "all") {
					break;
				}
			}
		}

		for (const tid of tids) {
			const allStarsTeamInd = tid === ALL_STAR_GAME_TIDS[0] ? 0 : 1;
			const players = [];
			for (const { pid } of allStars.teams[allStarsTeamInd]) {
				const p = await idb.cache.players.get(pid);

				// Can happen if player was deleted before starting sim
				if (p) {
					players.push(p);
				}
			}

			const depth = await team.genDepth(players);

			teams[tid] = await processTeam(
				{
					tid,
					playThroughInjuries: [0, 0],
					depth,
				},
				{
					cid: -1,
					did: -1,
					won: 0,
					lost: 0,
					tied: 0,
					otl: 0,
				},
				players,
			);
		}
	} else {
		for (const tid of tids) {
			let players = await idb.cache.players.indexGetAll("playersByTid", tid);
			if (playedToday !== undefined) {
				players = withoutPlayedToday(
					players.sort((a, b) => a.rosterOrder - b.rosterOrder),
					playedToday,
					g.get("numPlayersOnCourt"),
				);
			}
			const t = await idb.cache.teams.get(tid);

			if (!t) {
				throw new Error("Invalid tid");
			}

			const teamSeason = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsByTidSeason",
				[tid, g.get("season")],
			);
			if (!teamSeason) {
				throw new Error("Team season not found");
			}

			teams[tid] = await processTeam(t, teamSeason, players, playoffsOf?.(tid));
		}
	}

	return teams;
};

export default loadTeams;
