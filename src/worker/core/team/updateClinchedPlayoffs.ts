import { idb } from "../../db/index.ts";
import type {
	TeamSeason,
	Conditions,
	TeamStats,
	ByConf,
	Game,
} from "../../../common/types.ts";
import { PHASE } from "../../../common/constants.ts";
import { g, helpers, logEvent } from "../../util/index.ts";
import {
	genPlayoffSeriesFromTeams,
	getTidPlayIns,
	InvalidPlayoffSettingsError,
} from "../season/genPlayoffSeries.ts";
import {
	getHypotheticalTeam,
	type TeamSeasonRecord,
} from "./getHypotheticalTeam.ts";
import { getGamesLeftSchedule } from "../season/getGamesLeftSchedule.ts";
import { season } from "../index.ts";

type ClinchedPlayoffs = TeamSeason["clinchedPlayoffs"];

type TeamStatsRecord = Pick<TeamStats, "pts" | "oppPts" | "gp">;

const getClinchedPlayoffs = async (
	teamSeasons: TeamSeasonRecord[],
	teamStats: Map<number, TeamStatsRecord>,
	gamesLeft?: Map<number, number>,
	// A past season's settings (undefined: as they are now).
	ofSeason?: number,
) => {
	if (g.get("numGamesPlayoffSeries", ofSeason ?? "current").length === 0) {
		return teamSeasons.map(() => undefined);
	}

	const usePts = g.get("pointsFormula", ofSeason ?? "current") !== "";

	const gamesLeftByTid = gamesLeft ?? (await getGamesLeftSchedule());
	const getGamesLeft = (tid: number) => gamesLeftByTid.get(tid) ?? 0;

	// We can skip tiebreakers because we add an extra 0.1 to the best/worst case win totals. Without skipping tiebreakers, it's way too slow. You could imagine using tiebreakers only on the last few games of the season... but really it doesn't even work. The bestCases check below isn't actually using the schedule, and it doesn't consider all permutations of game outcomes (which technically would be necessary for all possible tiebreakers) - that would be needed.
	// const skipTiebreakers = teamSeasons.every(row => numGames - helpers.getTeamSeasonGp(row) > 3);
	const skipTiebreakers = true;

	const output: ClinchedPlayoffs[] = [];
	for (const t of teamSeasons) {
		const worstCases = teamSeasons.map((t2) => {
			const gamesLeft = getGamesLeft(t2.tid);

			// Even with gamesLeft 0, we still need this with skipTiebreakers because otherwise it will be overconfident despite knowing nothing about tiebreakers
			const applyGamesLeft = gamesLeft > 0 || skipTiebreakers;

			return getHypotheticalTeam({
				teamSeason: t2,
				teamStats: teamStats.get(t2.tid),
				won: applyGamesLeft && t2.tid !== t.tid ? gamesLeft : 0,

				// 0.1 extra is to simulate team losing all tie breakers
				lost: applyGamesLeft && t2.tid === t.tid ? gamesLeft + 0.1 : 0,
				usePts,
				season: ofSeason,
			});
		});

		// w - clinched play-in tournament
		// x - clinched playoffs
		// y - if byes exist - clinched bye
		// z - clinched #1 seed
		// o - eliminated
		let clinchedPlayoffs: ClinchedPlayoffs;

		const result = await genPlayoffSeriesFromTeams(worstCases, {
			season: ofSeason,
			skipTiebreakers,
		});

		if (result.tidPlayIn.includes(t.tid)) {
			// Play-in dominates any other classification
			clinchedPlayoffs = "w";
		} else {
			const matchups = result.series[0]!;
			for (const matchup of matchups) {
				if (matchup.home.tid === t.tid && matchup.home.seed === 1) {
					clinchedPlayoffs = "z";
				} else if (!matchup.away && matchup.home.tid === t.tid) {
					clinchedPlayoffs = "y";
				}
			}

			if (!clinchedPlayoffs) {
				if (result.tidPlayoffs.includes(t.tid)) {
					clinchedPlayoffs = "x";
				}
			}
		}

		if (!clinchedPlayoffs) {
			const bestCases = teamSeasons.map((t2) => {
				const gamesLeft = getGamesLeft(t2.tid);
				const applyGamesLeft = gamesLeft > 0 || skipTiebreakers;

				return getHypotheticalTeam({
					teamSeason: t2,
					teamStats: teamStats.get(t2.tid),

					// 0.1 extra is to simulate team winning all tie breakers
					won: applyGamesLeft && t2.tid === t.tid ? gamesLeft + 0.1 : 0,
					lost: applyGamesLeft && t2.tid !== t.tid ? gamesLeft : 0,
					usePts,
					season: ofSeason,
				});
			});

			const result = await genPlayoffSeriesFromTeams(bestCases, {
				season: ofSeason,
				skipTiebreakers,
			});
			if (
				!result.tidPlayoffs.includes(t.tid) &&
				!result.tidPlayIn.includes(t.tid)
			) {
				clinchedPlayoffs = "o";
			}
		}

		output.push(clinchedPlayoffs);
	}

	return output;
};

// A page's teams: their records as shown, and points per game.
type ShownTeam = {
	tid: number;
	seasonAttrs: Omit<TeamSeasonRecord, "tid">;
	stats?: Partial<TeamStatsRecord>;
};

// The marks for records as a page shows them, with these games still to play.
// Undefined where they can't be worked out.
export const getClinchedPlayoffsShown = async (
	teams: ShownTeam[],
	gamesLeft: Map<number, number>,
	season?: number,
): Promise<ClinchedPlayoffs[] | undefined> => {
	if (g.get("college")) {
		return teams.map(() => undefined);
	}

	const teamStats = new Map<number, TeamStatsRecord>();
	for (const t of teams) {
		const gp = t.stats?.gp ?? 0;
		teamStats.set(t.tid, {
			gp,
			pts: (t.stats?.pts ?? 0) * gp,
			oppPts: (t.stats?.oppPts ?? 0) * gp,
		});
	}
	try {
		return await getClinchedPlayoffs(
			teams.map((t) => ({ ...t.seasonAttrs, tid: t.tid })),
			teamStats,
			gamesLeft,
			season,
		);
	} catch (error) {
		if (error instanceof InvalidPlayoffSettingsError) {
			return;
		}
		throw error;
	}
};

// The marks as they stood going into regular season games still being played
// live (see liveGameGate.ts): from the records shown (a page's, those games
// taken out), those games still to play. Undefined to keep the marks as they
// are.
export const getClinchedPlayoffsBeforeLive = async (
	teams: ShownTeam[],
	liveGames: Iterable<Pick<Game, "playoffs" | "teams">>,
): Promise<ClinchedPlayoffs[] | undefined> => {
	const gamesLeft =
		g.get("phase") < PHASE.PLAYOFFS
			? await getGamesLeftSchedule()
			: new Map<number, number>();
	let live = false;
	for (const game of liveGames) {
		if (game.playoffs) {
			continue;
		}
		live = true;
		for (const { tid } of game.teams) {
			gamesLeft.set(tid, (gamesLeft.get(tid) ?? 0) + 1);
		}
	}
	return live ? await getClinchedPlayoffsShown(teams, gamesLeft) : undefined;
};

// We already know the playoff matchups, so just use those to derive the final clinched playoffs status. Much faster this way than running getClinchedPlayoffs with tiebreakers!
const getClinchedPlayoffsFinal = async (teamSeasons: TeamSeason[]) => {
	const playoffSeries = await idb.cache.playoffSeries.get(g.get("season"));
	if (!playoffSeries) {
		throw new Error("playoffSeries not found");
	}

	const playoffTids: number[] = [];
	const byeTids: number[] = [];
	const topSeedTids: number[] = [];

	const firstRound = playoffSeries.series[0];
	if (firstRound) {
		for (const { away, home } of firstRound) {
			if (home.seed === 1) {
				topSeedTids.push(home.tid);
			} else if (!away) {
				byeTids.push(home.tid);
			} else {
				playoffTids.push(home.tid);
			}

			if (away && !away.pendingPlayIn) {
				playoffTids.push(away.tid);
			}
		}
	}

	const playInTids = playoffSeries.playIns
		? getTidPlayIns(playoffSeries.playIns)
		: [];

	// w - clinched play-in tournament
	// x - clinched playoffs
	// y - if byes exist - clinched bye
	// z - clinched #1 seed
	// o - eliminated
	return teamSeasons.map(({ tid }) => {
		if (playInTids.includes(tid)) {
			return "w";
		}

		if (topSeedTids.includes(tid)) {
			return "z";
		}

		if (byeTids.includes(tid)) {
			return "y";
		}

		if (playoffTids.includes(tid)) {
			return "x";
		}

		return "o";
	});
};

const updateClinchedPlayoffs = async (
	finalStandings: boolean,
	conditions: Conditions,
) => {
	// College tournament bids come from conference tournaments and selection,
	// so there's nothing to clinch during the season.
	if (!finalStandings && g.get("college")) {
		return;
	}

	const teamSeasons = await idb.cache.teamSeasons.indexGetAll(
		"teamSeasonsBySeasonTid",
		[[g.get("season")], [g.get("season"), "Z"]],
	);

	let clinchedPlayoffs: ClinchedPlayoffs[];
	if (finalStandings) {
		// MUST BE AFTER PLAYOFF SERIES ARE SET!
		clinchedPlayoffs = await getClinchedPlayoffsFinal(teamSeasons);
	} else {
		const teamStatsArray = await idb.cache.teamStats.indexGetAll(
			"teamStatsByPlayoffsTid",
			[[false], [false, "Z"]],
		);
		const teamStats = new Map<number, TeamStats>();
		for (const row of teamStatsArray) {
			teamStats.set(row.tid, row);
		}

		try {
			clinchedPlayoffs = await getClinchedPlayoffs(teamSeasons, teamStats);
		} catch (error) {
			if (error instanceof InvalidPlayoffSettingsError) {
				// Can't figure out who clinched anything. The user will be told about the invalid settings when the playoffs are supposed to start
				return;
			}
			throw error;
		}
	}

	let playoffsByConf: ByConf | undefined;
	for (const [i, ts] of teamSeasons.entries()) {
		if (clinchedPlayoffs[i] !== ts.clinchedPlayoffs) {
			ts.clinchedPlayoffs = clinchedPlayoffs[i];

			let action = "";
			if (clinchedPlayoffs[i] === "w") {
				action = "clinched a play-in tournament spot";
			} else if (clinchedPlayoffs[i] === "x") {
				action = "clinched a playoffs spot";
			} else if (clinchedPlayoffs[i] === "y") {
				action = "clinched a first round bye";
			} else if (clinchedPlayoffs[i] === "z") {
				if (playoffsByConf === undefined) {
					playoffsByConf = await season.getPlayoffsByConf(g.get("season"));
				}
				action = `clinched ${playoffsByConf ? "a" : "the"} #1 seed`;
			} else if (clinchedPlayoffs[i] === "o") {
				action = "have been eliminated from playoff contention";
			}

			logEvent(
				{
					type: "playoffs",
					text: `The <a href="${helpers.leagueUrl([
						"roster",
						`${ts.abbrev}_${ts.tid}`,
						g.get("season"),
					])}">${ts.name}</a> ${action}.`,
					showNotification: ts.tid === g.get("userTid"),
					tids: [ts.tid],
					score: 10,
				},
				conditions,
			);

			await idb.cache.teamSeasons.put(ts);
		}
	}
};

export default updateClinchedPlayoffs;
