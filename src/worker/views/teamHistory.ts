import { getLiveShown } from "../util/liveGameShown.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { LiveShown, TeamSeason, Player } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { getBestPos } from "../core/player/checkJerseyNumberRetirement.ts";
import { bySport } from "../../common/sportFunctions.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { groupByUnique } from "../../common/utils.ts";
import { getPlayoffsByConfBySeason } from "./frivolitiesTeamSeasons.ts";
import { DEFAULT_TEAM_COLORS } from "../../common/constants.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import type { StatsLevel } from "../../common/college.ts";
import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonPage,
	schoolSecondTourneyText,
} from "../util/schoolRoundsWon.ts";
import { userSidIn } from "../core/collegeLevel/userSidHistory.ts";

const processInputs = (params: RouteParams<"teamHistory">) => {
	const tid = validateTeam(params.team, [], g.get("collegeLevel"));
	return { tid };
};

type PlayoffsByConfBySeason = Awaited<
	ReturnType<typeof getPlayoffsByConfBySeason>
>;

// A school's other titles: conference tournaments, and the second
// tournament (the Invitational).
export const schoolTitles = (teamSeasons: TeamSeason[]) => ({
	confTourneyTitles: teamSeasons.filter(
		(ts) => (ts as unknown as SchoolSeason).confTourneyWon,
	).length,
	secondTitles: teamSeasons.filter((ts) =>
		schoolSecondTourneyText(ts as unknown as SchoolSeason).startsWith("won "),
	).length,
	secondName: g.get("collegeSecondTourneyName") || "Invitational",
});

export const getHistoryTeam = (
	teamSeasons: TeamSeason[],
	playoffsByConfBySeason: Pick<PlayoffsByConfBySeason, "get">,
) => {
	let bestRecord;
	let worstRecord;
	let bestWinp = -Infinity;
	let worstWinp = Infinity;

	const history: {
		season: number;
		won: number;
		lost: number;
		tied?: number;
		otl?: number;
		playoffRoundsWon: number;
		numPlayoffRounds: number;
		roundsWonText: string;
		// (A school's Invitational run: its page.)
		roundsWonPage?: string;
		// (A school's conference that season: its standings.)
		cid?: number;
		name?: string;
		tid: number;
		abbrev: string;
		note?: string;
		colors: [string, string, string];
		imgURL?: string;
		imgURLSmall?: string;
	}[] = [];

	let totalWon = 0;
	let totalLost = 0;
	let totalTied = 0;
	let totalOtl = 0;
	let playoffAppearances = 0;
	let finalsAppearances = 0;
	let championships = 0;
	let lastChampionship = undefined;

	for (const teamSeason of teamSeasons) {
		// (A school's season, on the college level: the national tournament
		// for its playoffs, then the Invitational.)
		const school = isSchoolTid(teamSeason.tid);
		const numPlayoffRounds = school
			? SCHOOL_TOURNEY_ROUNDS
			: g.get("numGamesPlayoffSeries", teamSeason.season).length;

		history.push({
			season: teamSeason.season,
			won: teamSeason.won,
			lost: teamSeason.lost,
			tied: teamSeason.tied,
			otl: teamSeason.otl,
			playoffRoundsWon: teamSeason.playoffRoundsWon,
			roundsWonText:
				helpers.roundsWonText({
					playoffRoundsWon: teamSeason.playoffRoundsWon,
					numPlayoffRounds,
					playoffsByConf: school
						? false
						: playoffsByConfBySeason.get(teamSeason.season),
					college: school || undefined,
				}) ||
				(school
					? schoolSecondTourneyText(teamSeason as unknown as SchoolSeason)
					: ""),
			roundsWonPage: school
				? schoolRoundsWonPage(teamSeason as unknown as SchoolSeason)
				: undefined,
			numPlayoffRounds,
			cid: school ? teamSeason.cid : undefined,
			name:
				teamSeason.region && teamSeason.name
					? `${teamSeason.region} ${teamSeason.name}`
					: undefined,
			tid: teamSeason.tid,
			abbrev: teamSeason.abbrev ?? helpers.getAbbrev(teamSeason.tid),
			note: teamSeason.note,
			colors: teamSeason.colors ?? DEFAULT_TEAM_COLORS,
			imgURLSmall:
				teamSeason.imgURLSmall ??
				teamSeason.imgURL ??
				g.get("teamInfoCache")[teamSeason.tid]?.imgURLSmall ??
				g.get("teamInfoCache")[teamSeason.tid]?.imgURL,
		});
		totalWon += teamSeason.won;
		totalLost += teamSeason.lost;
		totalTied += teamSeason.tied;
		totalOtl += teamSeason.otl;

		if (teamSeason.playoffRoundsWon >= 0) {
			playoffAppearances += 1;
		}

		if (
			teamSeason.playoffRoundsWon >= numPlayoffRounds - 1 &&
			teamSeason.playoffRoundsWon >= 0
		) {
			finalsAppearances += 1;
		}

		if (teamSeason.playoffRoundsWon === numPlayoffRounds) {
			championships += 1;
			lastChampionship = teamSeason.season;
		}

		const gp = helpers.getTeamSeasonGp(teamSeason);
		if (gp > 0) {
			const winp = helpers.calcWinp(teamSeason);

			if (
				!bestRecord ||
				(winp >= bestWinp &&
					(teamSeason.won > bestRecord.won ||
						teamSeason.lost < bestRecord.lost))
			) {
				bestRecord = history.at(-1);
				bestWinp = winp;
			}

			if (
				!worstRecord ||
				(winp <= worstWinp &&
					(teamSeason.lost > worstRecord.lost ||
						teamSeason.won < worstRecord.won))
			) {
				worstRecord = history.at(-1);
				worstWinp = winp;
			}
		}
	}

	history.reverse(); // Show most recent season first

	const totalWinp = helpers.calcWinp({
		won: totalWon,
		lost: totalLost,
		tied: totalTied,
		otl: totalOtl,
	});

	return {
		history,
		totalWon,
		totalLost,
		totalTied,
		totalOtl,
		totalWinp,
		playoffAppearances,
		finalsAppearances,
		championships,
		bestRecord,
		worstRecord,
		lastChampionship,
	};
};

export const historyStats = bySport({
	baseball: ["gp", "keyStats", "war"],
	basketball: ["gp", "min", "pts", "trb", "ast", "per", "ewa"],
	football: ["gp", "keyStats", "av"],
	hockey: ["gp", "keyStats", "ops", "dps", "ps"],
} as const);

// Returns a function that turns a player into a row of the players table, or undefined if the player should not be shown. The player's stats should already be filtered to only teamSeasons. The returned function is synchronous, so it can be used in the map function of idb.merged.players.getAll, and then the full player objects are not all held in memory at once.
export const getHistoryPlayerProcessor = (
	teamSeasons: TeamSeason[],
	history: ReturnType<typeof getHistoryTeam>["history"],
	gmHistory: boolean,
	// Games still being played live left out (liveGameShown.ts).
	liveShown?: LiveShown,
	// "college": schools' seasons (their players' college lines).
	level: StatsLevel = "pro",
) => {
	const formatOptions = {
		attrs: [
			"pid",
			"firstName",
			"lastName",
			"injury",
			"tid",
			"hof",
			"watch",
			"jerseyNumber",
			"awards",
			"draft",
		],
		ratings: ["pos", "season"],
		stats: ["season", "abbrev", ...historyStats],
		liveShown,
		level,
	} as const;
	// Stats are already filtered to these team seasons, so they're the only ones that abbrevs are needed for
	const abbrevs = player.abbrevsFromTeamSeasons(teamSeasons);
	const formatPlayer = player.createFormatter(formatOptions, abbrevs);

	const champSeasons = new Set(
		history
			.filter((row) => row.playoffRoundsWon >= row.numPlayoffRounds)
			.map((row) => row.season),
	);

	return (pRaw: Player) => {
		const pFormatted = formatPlayer(pRaw);
		if (!pFormatted) {
			return;
		}

		// Not sure why this is necessary, but sometimes statsTids gets an entry but ratings doesn't
		if ((pFormatted.careerStats.gp ?? 0) <= 0) {
			return;
		}

		const { awards, draft, ratings, stats: playerStats, ...p } = pFormatted;

		let lastYr = "";
		const lastStats = playerStats.at(-1);
		if (lastStats) {
			lastYr = lastStats.season.toString();
			if (gmHistory) {
				lastYr += ` ${lastStats.abbrev}`;
			}
		}

		// (A college title is no award: his seasons on the title team.)
		const numRings =
			level === "college"
				? new Set(
						playerStats
							.map((row) => row.season)
							.filter((season) => champSeasons.has(season)),
					).size
				: awards.filter(
						(award) =>
							award.type === "Won Championship" &&
							champSeasons.has(award.season),
					).length;

		return {
			...p,
			// (Where he is now: a college line's tid is his school's, even once
			// he's left it.)
			tid: pRaw.tid,
			lastYr,
			numRings,
			// (A school's player who made it to the pros.)
			drafted:
				level === "college" && draft.round > 0 && draft.pick > 0
					? { year: draft.year, round: draft.round, pick: draft.pick }
					: undefined,

			// undefined as 2nd argument because we have already filtered stats before getting here
			pos: getBestPos({ ratings, stats: playerStats }, undefined),
		};
	};
};

export default defineView({
	id: "teamHistory",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("retiredJerseys") ||
			updateEvents.has("gameAttributes") ||
			inputs.tid !== prevInputs?.tid
		) {
			// A school (the college level): the same page, its national
			// tournament for the playoffs, its coaches' seasons for the user's.
			const school = isSchoolTid(inputs.tid);
			const level: StatsLevel = school ? "college" : "pro";
			const t = await idb.cache.teams.get(inputs.tid);
			if (!t) {
				if (school) {
					return { errorMessage: "Invalid team ID." } as never;
				}
				throw new Error("Invalid team ID number");
			}

			// (A game still being played live on somebody's screen isn't in this
			// season's line yet.)
			const liveShown = await getLiveShown();
			const teamSeasons = (
				await idb.merged.teamSeasons.getAll({
					tid: inputs.tid,
				})
			)
				.map((ts) => (liveShown ? liveShown.teamSeason(ts) : ts))
				// (A school's logo when its season row has none: letter marks.)
				.map((ts) =>
					school && !ts.imgURL ? { ...ts, imgURL: schoolLogo(t) } : ts,
				);

			const retiredJerseyNumbers = await Promise.all(
				(t.retiredJerseyNumbers ?? []).map(async (row) => {
					const ts = teamSeasons.find((ts) => ts.season === row.seasonTeamInfo);
					const teamInfo = {
						colors: ts ? ts.colors : t.colors,
						name: ts ? ts.name : t.name,
						region: ts ? ts.region : t.region,
					};

					let firstName;
					let lastName;
					let pos;
					let lastSeasonWithTeam = -Infinity;
					if (row.pid !== undefined) {
						const p = await idb.merged.players.get(row.pid);
						if (p) {
							firstName = p.firstName;
							lastName = p.lastName;
							pos = getBestPos(p, inputs.tid);
							for (const row of p.stats) {
								if (row.tid === inputs.tid && row.season > lastSeasonWithTeam) {
									lastSeasonWithTeam = row.season;
								}
							}
						}
					}

					return {
						...row,
						teamInfo,
						firstName,
						lastName,
						pos,
						lastSeasonWithTeam,
					};
				}),
			);

			const retiredByPid: Record<number, Set<string>> = {};
			for (const { pid, number } of retiredJerseyNumbers) {
				if (pid !== undefined) {
					if (!retiredByPid[pid]) {
						retiredByPid[pid] = new Set();
					}
					retiredByPid[pid].add(number);
				}
			}

			const playoffsByConfBySeason = await getPlayoffsByConfBySeason();
			const teamHistory = getHistoryTeam(teamSeasons, playoffsByConfBySeason);

			// Seasons when the user was the GM of this team
			// (A school's: the seasons this device's user coached it.)
			let userTeamSeasons = teamSeasons.filter((ts) =>
				school
					? userSidIn(ts.season) === sidOfTid(inputs.tid)
					: ts.season >= g.get("startingSeason") &&
						g.get("userTid", ts.season) === inputs.tid,
			);

			// If the user was the GM for every season of this team and never controlled any other team, the user-specific UI would just duplicate the normal UI, so hide it. Checking for other userTid entries prevents it from being hidden for some teams but not others in the same league.
			if (
				userTeamSeasons.length === teamSeasons.length &&
				(school
					? new Set(teamSeasons.map((ts) => userSidIn(ts.season))).size === 1
					: g.getRaw("userTid").length === 1)
			) {
				userTeamSeasons = [];
			}
			// In multi-team mode there's no one team that was "yours", so no "with
			// you as GM" view or marks at all.
			if (!school && g.get("userTids").length > 1) {
				userTeamSeasons = [];
			}
			const userSeasons = userTeamSeasons.map((ts) => ts.season);
			const userSeasonsSet = new Set(userSeasons);
			let userTotals;
			let processUserPlayer:
				| ReturnType<typeof getHistoryPlayerProcessor>
				| undefined;
			if (userTeamSeasons.length > 0) {
				// history is not returned, since it's a subset of teamHistory.history
				const { history, ...userHistory } = getHistoryTeam(
					userTeamSeasons,
					playoffsByConfBySeason,
				);
				userTotals = {
					...userHistory,
					numSeasons: history.length,
				};
				processUserPlayer = getHistoryPlayerProcessor(
					userTeamSeasons,
					history,
					false,
					liveShown,
					level,
				);
			}

			const processPlayer = getHistoryPlayerProcessor(
				teamSeasons,
				teamHistory.history,
				false,
				liveShown,
				level,
			);

			// Numbers the team has pre-retired, by player.
			const preRetiredByPid = new Map(
				(t.preRetiredJerseyNumbers ?? []).map((row) => [row.pid, row.number]),
			);

			// Same as players, but only counting stats from userSeasons
			const userPlayers: (NonNullable<ReturnType<typeof processPlayer>> & {
				retirableJerseyNumbers: Record<string, number[]>;
				preRetiredJerseyNumber: string | undefined;
			})[] = [];

			const players = addFirstNameShort(
				(
					await idb.merged.players.getAll(
						{ statsTid: inputs.tid },
						{
							map: (pRaw) => {
								// Only stats for this team. This makes a new object, so the player in the cache is not changed.
								const stats = pRaw.stats.filter(
									(row) => row.tid === inputs.tid,
								);

								const row = processPlayer({ ...pRaw, stats });
								if (!row) {
									return;
								}

								const retirableJerseyNumbers: Record<string, number[]> = {};
								for (const { gp, jerseyNumber, playoffs, season } of stats) {
									if (
										!playoffs &&
										(gp ?? 0) > 0 &&
										jerseyNumber !== undefined &&
										!retiredByPid[pRaw.pid]?.has(jerseyNumber)
									) {
										retirableJerseyNumbers[jerseyNumber] ??= [];
										retirableJerseyNumbers[jerseyNumber].push(season);
									}
								}

								const preRetiredJerseyNumber = preRetiredByPid.get(pRaw.pid);

								if (processUserPlayer) {
									const userRow = processUserPlayer({
										...pRaw,
										stats: stats.filter((row) =>
											userSeasonsSet.has(row.season),
										),
									});
									if (userRow) {
										// Jersey retirement is still based on all seasons with this team
										userPlayers.push({
											...userRow,
											retirableJerseyNumbers,
											preRetiredJerseyNumber,
										});
									}
								}

								return {
									...row,
									retirableJerseyNumbers,
									preRetiredJerseyNumber,
								};
							},
						},
					)
				).filter((p) => p !== undefined),
			);

			const playersByPid = groupByUnique(players, "pid");
			const retiredJerseyNumbers2 = retiredJerseyNumbers.map((row) => {
				let numRings = 0;
				if (row.pid !== undefined) {
					numRings = playersByPid[row.pid]?.numRings ?? 0;
				}

				return {
					firstName: row.firstName,
					lastName: row.lastName,
					number: row.number,
					pid: row.pid,
					pos: row.pos,
					score: row.score,
					lastSeasonWithTeam: row.lastSeasonWithTeam,
					seasonRetired: row.seasonRetired,
					seasonTeamInfo: row.seasonTeamInfo,
					teamInfo: row.teamInfo,
					text: row.text,
					numRings,
				};
			});

			return {
				...teamHistory,
				players,
				stats: historyStats,
				tid: inputs.tid,
				retiredJerseyNumbers: retiredJerseyNumbers2,
				userPlayers: processUserPlayer
					? addFirstNameShort(userPlayers)
					: undefined,
				userSeasons,
				userTotals,
				school: school ? schoolTitles(teamSeasons) : undefined,
			};
		}
	},
});
