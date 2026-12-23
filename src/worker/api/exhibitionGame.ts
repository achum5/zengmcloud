import { coarseAtLevel, shownCoarseLevel } from "../../common/coarsenRating.ts";
import { SCHOOL_TID_OFFSET } from "../../common/college.ts";
import {
	DEFAULT_PLAY_THROUGH_INJURIES,
	DEFAULT_STADIUM_CAPACITY,
	EXHIBITION_GAME_SETTINGS,
	PHASE,
} from "../../common/constants.ts";
import { last, orderBy } from "../../common/utils.ts";
import type {
	Conditions,
	GameAttributesLeague,
	Team,
} from "../../common/types.ts";
import type {
	ExhibitionGameAttributes,
	ExhibitionTeam,
} from "../../ui/views/Exhibition/index.tsx";
import { GameSim, player, realRosters, team } from "../core/index.ts";
import { processTeam } from "../core/game/loadTeams.ts";
import { gameSimToBoxScore } from "../core/game/writeGameStats.ts";
import { getRosterOrderByPid } from "../core/team/rosterAutoSort.basketball.ts";
import { connectLeague, idb } from "../db/index.ts";
import { getPlayersActiveSeason } from "../db/merged/players.ts";
import { g, helpers, local, toUI } from "../util/index.ts";
import {
	COURT_RATING_KEYS,
	courtRatingsOf,
	FIELD_RATING_KEYS,
	freezeRatings,
} from "../util/courtRatings.ts";
import { putHands } from "../util/courtHands.ts";
import {
	keepExhibitionTeams,
	nextExhibitionPids,
} from "../util/exhibitionPlayers.ts";
import {
	dressRealTeams,
	exhibitionBroadcast,
	exhibitionLook,
	onCourt,
} from "../util/exhibitionLooks.ts";
import { boxScoreToLiveSim } from "../views/liveGame.ts";
import { getPlayoffsByConfFromSettings } from "../core/season/getPlayoffsByConf.ts";
import { unwrapGameAttribute } from "../../common/unwrapGameAttribute.ts";
import { randInt } from "../../common/random.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { hideTeamOvr } from "../../common/teamRatings.ts";
import { exhibitionHasDh } from "../../common/exhibitionHasDh.ts";

export const getLeagues = async () => {
	const leagues = await idb.meta.getAll("leagues");
	return leagues
		.map((league) => ({
			lid: league.lid,
			name: league.name,
		}))
		.reverse();
};

export const getSeasons = async (lid: number) => {
	const league = await connectLeague(lid);
	const store = league.transaction("gameAttributes").store;
	const season = await store.get("season");
	const startingSeason = await store.get("startingSeason");

	league.close();

	// League database might be missing or corrupted, in which case it can't be used
	if (
		!season ||
		typeof season.value !== "number" ||
		!startingSeason ||
		typeof startingSeason.value !== "number"
	) {
		return;
	}

	return {
		seasonStart: startingSeason.value,
		seasonEnd: season.value,
	};
};

type ExhibitionTeamWithPop = ExhibitionTeam & {
	pop: number;
};

const getSeasonInfoLeague = async ({
	lid,
	season,
	pidOffset,
}: {
	lid: number;
	season: number;
	pidOffset: number;
}) => {
	const league = await connectLeague(lid);

	const getGameAttribute = async <T extends keyof GameAttributesLeague>(
		key: T,
	): Promise<GameAttributesLeague[T]> => {
		const value =
			(await gameAttributesStore.get(key))?.value ?? defaultGameAttributes[key];
		return unwrapGameAttribute(
			{
				[key]: value,
			},
			key,
		);
	};

	const gameAttributes: Partial<GameAttributesLeague> = {};
	const gameAttributesStore = league.transaction("gameAttributes").store;
	for (const key of EXHIBITION_GAME_SETTINGS) {
		const value = await getGameAttribute(key);
		gameAttributes[key] = value as any;
	}

	// This league hides team ratings, so the teams it exports carry that with
	// them - otherwise Exhibition would be a way to look up any team's rating in
	// a league where the setting is on.
	const hideOvr = hideTeamOvr({
		challengeNoRatings: await getGameAttribute("challengeNoRatings"),
		hideTeamRatings: await getGameAttribute("hideTeamRatings"),
	});

	// Same idea for Coarse Ratings: a league that shows ratings to the tens digit
	// shouldn't have the exact numbers readable through Exhibition.
	// (Pro teams, so not when that league's coarse ratings are college only.)
	const coarseRatings =
		(await getGameAttribute("hideRatingsOnesDigit")) &&
		coarseAtLevel(
			shownCoarseLevel(
				await getGameAttribute("collegeLevel"),
				await getGameAttribute("hideRatingsOnesDigitLevel"),
			),
			"pro",
		);

	const numGamesPlayoffSeries = await getGameAttribute("numGamesPlayoffSeries");
	const currentSeason = await getGameAttribute("season");
	const currentPhase = await getGameAttribute("phase");
	const confs = await getGameAttribute("confs");
	const playoffsByConf = await getGameAttribute("playoffsByConf");

	const isCurrentOngoingSeason =
		season === currentSeason && currentPhase < PHASE.DRAFT;

	// (Pro teams: schools' rows come after them.)
	const teams = await league
		.transaction("teams")
		.store.getAll(IDBKeyRange.upperBound(SCHOOL_TID_OFFSET, true));
	const teamSeasons = await league
		.transaction("teamSeasons")
		.store.index("season, tid")
		// (Pro teams: schools' rows come after them.)
		.getAll(
			IDBKeyRange.bound([season], [season, SCHOOL_TID_OFFSET], false, true),
		);

	let pid = pidOffset;

	// g.season might not be set yet (fresh worker), but it's needed by addStatsRow and player.updateValues below
	g.setWithoutSavingToDB("season", season);

	const players = (await getPlayersActiveSeason(league, season)).filter((p) => {
		// Keep players who ended the season on this team. Not perfect, will miss released players. Second check is for players added to the team in God Mode during the playoffs.
		let seasonStats =
			p.stats.findLast((row) => row.season === season && !row.playoffs) ??
			p.stats.findLast((row) => row.season === season);
		if (isCurrentOngoingSeason && (!seasonStats || seasonStats.tid !== p.tid)) {
			// For current season, use p.tid as source of truth, to handle players who may not have a stats row yet
			player.addStatsRow(p, season, false);
			seasonStats = p.stats.at(-1);
		}
		if (!seasonStats) {
			return false;
		}
		p.stats = [seasonStats];

		// Also filter ratings here, why  not
		const seasonRatings = p.ratings.findLast((row) => row.season === season);
		if (!seasonRatings) {
			return false;
		}
		p.ratings = [seasonRatings];

		return true;
	});
	// stats always has one row, from the filter above
	const playersByTid = Map.groupBy(players, (p) => p.stats[0]!.tid);

	const playoffSeries = await league
		.transaction("playoffSeries")
		.store.get(season);

	const exhibitionTeams: ExhibitionTeamWithPop[] = await Promise.all(
		teamSeasons.map(async (teamSeason) => {
			const tid = teamSeason.tid;
			const t = teams[tid]!;

			let roundsWonText;
			if (season === currentSeason && currentPhase < PHASE.PLAYOFFS) {
				roundsWonText = "";
			} else {
				roundsWonText = helpers.roundsWonText({
					playoffRoundsWon: teamSeason.playoffRoundsWon,
					numPlayoffRounds: numGamesPlayoffSeries.length,
					// Not in a league, so this can't use getPlayoffsByConf
					playoffsByConf:
						playoffSeries?.byConf ??
						getPlayoffsByConfFromSettings({
							confs,
							playoffsByConf,
						}),
					showMissedPlayoffs: true,
				});
			}

			const translatePids: Record<number, number> = {};

			const teamPlayers = playersByTid.get(tid) ?? [];
			for (const p of teamPlayers) {
				translatePids[p.pid] = pid;
				p.pid = pid;
				pid += 1;

				// No fatigue in exhibition game
				if (
					__SPORT === "baseball" &&
					p.pFatigue !== undefined &&
					p.pFatigue > 0
				) {
					p.pFatigue = 0;
				}
				if (
					__SPORT === "hockey" &&
					p.numConsecutiveGamesG !== undefined &&
					p.numConsecutiveGamesG > 0
				) {
					p.numConsecutiveGamesG = 0;
				}

				// Reset to default, because we don't know what it should be
				if (!isCurrentOngoingSeason) {
					if (__SPORT === "basketball") {
						p.ptModifier = 1;
					}

					p.injury = {
						type: "Healthy",
						gamesRemaining: 0,
					};
				}
			}

			if (!isCurrentOngoingSeason) {
				// Update player values, since it will be needed for either depth chart or rosterOrder
				g.setWithoutSavingToDB("numActiveTeams", 2);
				local.playerOvrMean = 48;
				local.playerOvrStd = 10;
				local.playerOvrMeanStdStale = false;
				for (const p of teamPlayers) {
					await player.develop(p, 0, false, 1);
					await player.updateValues(p);
				}

				// Reset rosterOrder for past seasons, since we don't store it
				if (__SPORT === "basketball") {
					const rosterOrderByPid = getRosterOrderByPid(
						teamPlayers.map((p) => ({
							pid: p.pid,
							valueNoPot: p.valueNoPot,
							valueNoPotFuzz: p.valueNoPotFuzz,
							ratings: {
								pos: last(p.ratings).pos,
							},
						})),
						tid,
						false,
					);
					for (const p of teamPlayers) {
						const rosterOrder = rosterOrderByPid.get(p.pid);
						if (rosterOrder !== undefined) {
							p.rosterOrder = rosterOrder;
						}
					}
				}
			}

			const translateDepthPids = (depth: Team["depth"]) => {
				if (!depth) {
					return;
				}

				for (const [key, pids] of Object.entries(depth)) {
					if (__SPORT === "baseball" && (key === "L" || key === "LP")) {
						// These are not actually pids
						continue;
					}

					(depth as any)[key] = pids
						.filter((pid) => translatePids[pid] !== undefined)
						.map((pid) => translatePids[pid]);
				}

				return depth;
			};

			return {
				abbrev: teamSeason.abbrev ?? t.abbrev,
				imgURL: teamSeason.imgURL ?? t.imgURL,
				imgURLSmall: teamSeason.imgURLSmall ?? t.imgURLSmall,
				region: teamSeason.region ?? t.region,
				name: teamSeason.name ?? t.name,
				pop: teamSeason.pop ?? t.pop,
				colors: teamSeason.colors ?? t.colors,
				jersey: teamSeason.jersey ?? t.jersey,
				stadiumCapacity: teamSeason.stadiumCapacity ?? t.stadiumCapacity,
				tid,
				lid,
				season,
				seasonInfo: {
					won: teamSeason.won,
					lost: teamSeason.lost,
					tied: teamSeason.tied,
					otl: teamSeason.otl,
					roundsWonText,
				},
				ovr: 0,
				hideOvr,
				coarseRatings,
				ovrHealthy: 0,
				players: teamPlayers,

				// If current season, use current depth. Otherwise, auto generate later.
				depth: isCurrentOngoingSeason ? translateDepthPids(t.depth) : undefined,
			};
		}),
	);

	league.close();

	return {
		gameAttributes,
		teams: exhibitionTeams,
	};
};

export const getSeasonInfo = async (
	options:
		| {
				type: "real";
				season: number;
				// The side of the Exhibition page they are for, to play a game
				// with (see exhibitionPlayers.ts). None: just to look at.
				side?: number;
		  }
		| {
				type: "league";
				lid: number;
				season: number;
				side?: number;
		  },
) => {
	let gameAttributes: Partial<GameAttributesLeague>;
	let teams: ExhibitionTeamWithPop[];
	const { side, ...from } = options;
	const pidOffset = side === undefined ? 0 : nextExhibitionPids();
	if (from.type === "real") {
		const info = await realRosters.getLeagueInfo({
			phase: PHASE.PLAYOFFS,
			randomDebuts: false,
			randomDebutsKeepCurrent: false,
			realDraftRatings: "rookie",
			realStats: "lastSeason",
			includeSeasonInfo: true,
			includePlayers: false,
			...from,
			pidOffset,
		});
		gameAttributes = info.gameAttributes;
		teams = info.teams as any;
		if (side !== undefined) {
			await dressRealTeams(teams, from.season);
		}
	} else {
		const info = await getSeasonInfoLeague({ ...from, pidOffset });
		gameAttributes = info.gameAttributes;
		teams = info.teams;
	}

	if (!local.exhibitionGamePlayers) {
		local.exhibitionGamePlayers = {};

		// Some value here is needed for ratingsStatsPopoverInfo and game sim
		g.setWithoutSavingToDB("season", 0);
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("numActiveTeams", 2);
	}

	for (const t of teams) {
		t.players = orderBy(t.players, (p) => last(p.ratings).ovr, "desc");
		const ovrPlayers = t.players.map((p) => ({
			pid: p.pid,
			injury: p.injury,
			value: p.value,
			ratings: {
				ovr: last(p.ratings).ovr,
				ovrs: last(p.ratings).ovrs,
				pos: last(p.ratings).pos,
			},
		}));
		t.ovr = team.ovr(ovrPlayers, {
			accountForInjuredPlayers: {
				numDaysInFuture: 0,
				playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
			},
		});
		t.ovrHealthy = team.ovr(ovrPlayers);

		// The UI shows the starting lineup, and lets the user change the starting pitcher, so the depth chart is needed before the game is simmed
		if (__SPORT === "baseball" && !hasCompleteBaseballDepth(t)) {
			t.depth = await team.genDepth(t.players);
		}
	}

	if (side !== undefined) {
		keepExhibitionTeams(side, teams);
	}

	return {
		gameAttributes,
		teams,
	};
};

// Depth charts from the current season can be missing players, such as ones who were released
const hasCompleteBaseballDepth = (t: ExhibitionTeam) => {
	const depth = t.depth;
	if (!depth || !("LP" in depth)) {
		return false;
	}

	return [depth.D, depth.DP, depth.P].every((pids) => {
		const pidsSet = new Set(pids);
		return (
			pidsSet.size === t.players.length &&
			t.players.every((p) => pidsSet.has(p.pid))
		);
	});
};

type ExhibitionGamePhase =
	| (typeof PHASE)["REGULAR_SEASON"]
	| (typeof PHASE)["PLAYOFFS"];

export const simExhibitionGame = async (
	{
		neutralSite,
		healInjuries,
		gameAttributes,
		phase,
		teams,
	}: {
		neutralSite: boolean;
		healInjuries: boolean;
		gameAttributes: ExhibitionGameAttributes;
		phase: ExhibitionGamePhase;
		teams: [ExhibitionTeam, ExhibitionTeam];
	},
	conditions: Conditions,
) => {
	// Played outside any league, so by a new league's settings, but for the ones
	// chosen here.
	for (const key of helpers.keys(defaultGameAttributes)) {
		g.setWithoutSavingToDB(key, defaultGameAttributes[key]);
	}
	g.setWithoutSavingToDB("season", Math.max(...teams.map((t) => t.season)));
	g.setWithoutSavingToDB("phase", phase);
	g.setWithoutSavingToDB("userTids", [0, 1]);
	g.setWithoutSavingToDB("userTid", 0);
	for (const key of EXHIBITION_GAME_SETTINGS) {
		g.setWithoutSavingToDB(key, gameAttributes[key]);
	}

	const teamsProcessed = (await Promise.all(
		teams.map(async (t, tid) => {
			const players = healInjuries
				? t.players.map((p) => ({
						...p,
						injury: { type: "Healthy", gamesRemaining: 0 },
					}))
				: t.players;

			let depth: Team["depth"];
			if (t.depth) {
				depth = t.depth;
			} else if (__SPORT !== "basketball") {
				depth = await team.genDepth(players);
			}

			return processTeam(
				{
					tid,
					playThroughInjuries: DEFAULT_PLAY_THROUGH_INJURIES,
					depth,
					exhibition: true,
				},
				{
					won: t.seasonInfo?.won ?? 0,
					lost: t.seasonInfo?.lost ?? 0,
					tied: t.seasonInfo?.tied ?? 0,
					otl: t.seasonInfo?.otl ?? 0,
					cid: 0,
					did: 0,
				},
				players,
			);
		}),
	)) as [any, any];

	const dh = exhibitionHasDh(gameAttributes.dh);

	for (const t of teamsProcessed) {
		if (t.depth !== undefined) {
			t.depth = team.getDepthPlayers(t.depth, t.player, dh);
		}
	}

	// Box score components use gid as their React key, so each exhibition game needs a different one
	const gid = randInt(0, 1000000000);

	const result = new GameSim({
		gid,
		day: -1,
		teams: teamsProcessed,
		doPlayByPlay: true,
		homeCourtFactor: 1,
		neutralSite,
		allStarGame: false,
		baseInjuryRate: g.get("injuryRate"),
		dh,
	}).run();

	const ratingKeys =
		__SPORT === "football" ? FIELD_RATING_KEYS : COURT_RATING_KEYS;

	// Hacky way to skip playoff database access in gameSimToBoxScore
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);

	const { gameStats: boxScore } = await gameSimToBoxScore(
		result,
		DEFAULT_STADIUM_CAPACITY,
	);

	const looks = [
		await exhibitionLook(teams[0]),
		await exhibitionLook(teams[1]),
	] as const;

	const liveSim = await boxScoreToLiveSim({
		allStars: undefined,
		confetti: false,
		boxScore: {
			...boxScore,
			frozenRatings: freezeRatings(
				Object.assign(
					{},
					...teams.map((t) => courtRatingsOf(t.players, t.season, ratingKeys)),
				),
				ratingKeys,
			),
		} as typeof boxScore,
		playByPlay: result.playByPlay as any,
		teamSeasonOverrides: [
			{ ...teams[0], ...onCourt(looks[0]) },
			{ ...teams[1], ...onCourt(looks[1]) },
		],
	});
	for (const i of [0, 1] as const) {
		liveSim.initialBoxScore.teams[i].season = teams[i].season;
	}

	liveSim.initialBoxScore.exhibition = true;

	// The home team's building and ball, both teams' broadcasts, and the hand
	// each man shoots with: as loadLiveGame has a league's game.
	if (__SPORT === "basketball") {
		const { arena, ball } = looks[0];
		Object.assign(liveSim.initialBoxScore, {
			arena,
			...(ball ? { ball } : {}),
			...exhibitionBroadcast(looks),
		});
		for (const t of liveSim.initialBoxScore.teams) {
			await putHands({ teams: [t] }, undefined, t.season);
		}
	}

	await toUI(
		"realtimeUpdate",
		[
			[],
			"/exhibition/game",
			{
				liveSim,
			},
		],
		conditions,
	);
};
