import type { IDBPDatabase } from "@dumbmatter/idb";
import { coarseAtLevel, shownCoarseLevel } from "../../common/coarsenRating.ts";
import {
	isSchoolTid,
	SCHOOL_TID_OFFSET,
	sidOfTid,
	type StatsLevel,
	statsRowsAt,
} from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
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
import { createGameSim, player, realRosters, team } from "../core/index.ts";
import { processTeam } from "../core/game/loadTeams.ts";
import type { CollegeSides } from "../core/GameSim.basketball/index.ts";
import { gameSimToBoxScore } from "../core/game/writeGameStats.ts";
import { getRosterOrderByPid } from "../core/team/rosterAutoSort.basketball.ts";
import { connectLeague, idb } from "../db/index.ts";
import { COLLEGE_RULES } from "../core/collegeLevel/rules.ts";
import {
	COLLEGE_SHOT_CLOCK,
	COLLEGE_TUNING,
} from "../core/collegeLevel/simGame.ts";
import { getPlayersActiveSeason } from "../db/merged/players.ts";
import type { LeagueDB } from "../db/connectLeague.ts";
import { schoolRoundsWonText } from "../util/schoolRoundsWon.ts";
import { gidOutsideSchedule } from "../util/gidOutsideSchedule.ts";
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
	const collegeLevel = await store.get("collegeLevel");

	try {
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
			// Its college level's, if it has one: the seasons its schools have
			// rows for.
			college: collegeLevel?.value
				? await getCollegeSeasons(league, startingSeason.value, season.value)
				: undefined,
		};
	} finally {
		league.close();
	}
};

const schoolsOfSeason = (season: number) =>
	IDBKeyRange.bound([season, SCHOOL_TID_OFFSET], [season, Infinity]);

const getCollegeSeasons = async (
	league: IDBPDatabase<LeagueDB>,
	first: number,
	last: number,
) => {
	const index = league.transaction("teamSeasons").store.index("season, tid");
	const seasons = [];
	for (let season = first; season <= last; season++) {
		if ((await index.getKey(schoolsOfSeason(season))) !== undefined) {
			seasons.push(season);
		}
	}
	return seasons.length > 0
		? { seasonStart: seasons[0]!, seasonEnd: seasons.at(-1)! }
		: undefined;
};

type ExhibitionTeamWithPop = ExhibitionTeam & {
	pop: number;
};

// Everybody who could have been on one of the season's teams, or on the one
// school asked for. (A list of all the schools does without: thousands of
// players, for one roster.)
const readPlayers = async (
	league: IDBPDatabase<LeagueDB>,
	season: number,
	level: StatsLevel,
	tid: number | undefined,
) => {
	if (level === "pro") {
		return getPlayersActiveSeason(league, season);
	}
	if (tid === undefined) {
		return [];
	}
	const store = league.transaction("players").store;
	// (There now, and any who have played for it.)
	const players = [
		...(await store.index("tid").getAll(tid)),
		...(await store.index("statsTids").getAll(tid)),
	];
	return [...new Map(players.map((p) => [p.pid, p])).values()];
};

const getSeasonInfoLeague = async ({
	lid,
	season,
	pidOffset,
	level,
	tid: onlyTid,
}: {
	lid: number;
	season: number;
	pidOffset: number;
	level: StatsLevel;
	// Just this one.
	tid?: number;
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
		const value =
			level === "college" && Object.hasOwn(COLLEGE_RULES, key)
				? COLLEGE_RULES[key]
				: await getGameAttribute(key);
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
	// (Not when that league's coarse ratings are the other level's only.)
	const coarseRatings =
		(await getGameAttribute("hideRatingsOnesDigit")) &&
		coarseAtLevel(
			shownCoarseLevel(
				await getGameAttribute("collegeLevel"),
				await getGameAttribute("hideRatingsOnesDigitLevel"),
			),
			level,
		);

	const numGamesPlayoffSeries = await getGameAttribute("numGamesPlayoffSeries");
	const currentSeason = await getGameAttribute("season");
	const currentPhase = await getGameAttribute("phase");
	const confs = await getGameAttribute("confs");
	const playoffsByConf = await getGameAttribute("playoffsByConf");
	if (level === "college") {
		// This league's tournaments, for schoolRoundsWonText
		for (const key of [
			"collegeTourneyName",
			"collegeTourneyNames",
			"collegeSecondTourneyName",
			"collegeSecondTourneyField",
		] as const) {
			g.setWithoutSavingToDB(key, await getGameAttribute(key));
		}
	}

	const isCurrentOngoingSeason =
		season === currentSeason && currentPhase < PHASE.DRAFT;

	// (Schools' rows come after the pro teams'.)
	const teams = await league
		.transaction("teams")
		.store.getAll(
			level === "college"
				? IDBKeyRange.lowerBound(SCHOOL_TID_OFFSET)
				: IDBKeyRange.upperBound(SCHOOL_TID_OFFSET, true),
		);
	const teamsByTid = new Map(teams.map((t) => [t.tid, t]));
	const teamSeasons = await league
		.transaction("teamSeasons")
		.store.index("season, tid")
		.getAll(
			onlyTid !== undefined
				? IDBKeyRange.only([season, onlyTid])
				: level === "college"
					? schoolsOfSeason(season)
					: IDBKeyRange.bound(
							[season],
							[season, SCHOOL_TID_OFFSET],
							false,
							true,
						),
		);

	let pid = pidOffset;

	// g.season might not be set yet (fresh worker), but it's needed by addStatsRow and player.updateValues below
	g.setWithoutSavingToDB("season", season);

	const players = (await readPlayers(league, season, level, onlyTid)).filter(
		(p) => {
			// (A recruit, or somebody who has left school.)
			if (
				level === "college" &&
				isCurrentOngoingSeason &&
				!isSchoolTid(p.tid)
			) {
				return false;
			}

			// Keep players who ended the season on this team. Not perfect, will miss released players. Second check is for players added to the team in God Mode during the playoffs.
			const levelStats = statsRowsAt(p.stats, level);
			let seasonStats =
				levelStats.findLast((row) => row.season === season && !row.playoffs) ??
				levelStats.findLast((row) => row.season === season);
			if (
				isCurrentOngoingSeason &&
				(!seasonStats || seasonStats.tid !== p.tid)
			) {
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
		},
	);
	// stats always has one row, from the filter above
	const playersByTid = Map.groupBy(players, (p) => p.stats[0]!.tid);

	const playoffSeries = await league
		.transaction("playoffSeries")
		.store.get(season);

	const exhibitionTeams: ExhibitionTeamWithPop[] = await Promise.all(
		teamSeasons.map(async (teamSeason) => {
			const tid = teamSeason.tid;
			const t = teamsByTid.get(tid)!;
			const sid = isSchoolTid(tid) ? sidOfTid(tid) : undefined;

			let roundsWonText;
			if (season === currentSeason && currentPhase < PHASE.PLAYOFFS) {
				roundsWonText = "";
			} else if (sid !== undefined) {
				roundsWonText = schoolRoundsWonText(teamSeason as any);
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

			const imgURL = teamSeason.imgURL ?? t.imgURL;

			return {
				abbrev: teamSeason.abbrev ?? t.abbrev,
				imgURL:
					sid === undefined
						? imgURL
						: schoolLogo({ sid, abbrev: t.abbrev, imgURL }),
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
				// (The team ratings' scale is the pros'. At a school's talent it
				// reads -100, so nothing in the game shows it for one.)
				hideOvr: hideOvr || sid !== undefined,
				coarseRatings,
				ovrHealthy: 0,
				players: teamPlayers,
				rosterLater: sid !== undefined && onlyTid === undefined,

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

// Exhibition games are played outside any league, so by a new league's
// settings, but for the ones chosen for the game.
const setOutsideLeague = () => {
	for (const key of helpers.keys(defaultGameAttributes)) {
		g.setWithoutSavingToDB(key, defaultGameAttributes[key]);
	}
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
				// Its pro teams, or its schools: all of them without their
				// players (thousands), or the one asked for with them.
				level?: StatsLevel;
				tid?: number;
		  },
) => {
	if (!local.exhibitionGamePlayers) {
		local.exhibitionGamePlayers = {};

		// Its players are shown (ratingsStatsPopoverInfo) before any game is
		// played.
		setOutsideLeague();
		g.setWithoutSavingToDB("season", 0);
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		g.setWithoutSavingToDB("numActiveTeams", 2);
	}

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
		const info = await getSeasonInfoLeague({
			...from,
			level: from.level ?? "pro",
			pidOffset,
		});
		gameAttributes = info.gameAttributes;
		teams = info.teams;
	}

	for (const t of teams) {
		if (t.rosterLater) {
			continue;
		}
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
		collegeRules,
		phase,
		teams,
	}: {
		neutralSite: boolean;
		healInjuries: boolean;
		gameAttributes: ExhibitionGameAttributes;
		// The settings are a college game's.
		collegeRules?: boolean;
		phase: ExhibitionGamePhase;
		teams: [ExhibitionTeam, ExhibitionTeam];
	},
	conditions: Conditions,
) => {
	setOutsideLeague();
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

	const sids = teams.map((t) =>
		isSchoolTid(t.tid) ? sidOfTid(t.tid) : undefined,
	);

	// Box score components use gid as their React key, so each exhibition game needs a different one
	const gid = gidOutsideSchedule(sids[0] !== undefined);

	const result = createGameSim({
		gid,
		day: -1,
		teams: teamsProcessed,
		doPlayByPlay: true,
		homeCourtFactor: 1,
		neutralSite,
		allStarGame: false,
		baseInjuryRate: g.get("injuryRate"),
		dh,
		...(collegeRules ? { shotClock: COLLEGE_SHOT_CLOCK } : {}),
		college: sids.map((sid) =>
			sid === undefined ? undefined : COLLEGE_TUNING,
		) as CollegeSides,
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
		if (sids[i] !== undefined) {
			liveSim.initialBoxScore.teams[i].sid = sids[i];
		}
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
