import { isSchoolTid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import type { TeamSeason, ByConf } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { PHASE } from "../../common/constants.ts";
import { team } from "../core/index.ts";
import hasTies from "../core/season/hasTies.ts";
import { orderBy, type OrderBySortParams } from "../../common/utils.ts";
import { getPlayoffsByConf } from "../core/season/getPlayoffsByConf.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { teamOvrVisibleForSeason } from "../../common/teamRatings.ts";
import {
	SCHOOL_TOURNEY_ROUNDS,
	schoolRoundsWonText,
} from "../util/schoolRoundsWon.ts";

const processInputs = (params: RouteParams<"frivolitiesTeamSeasons">) => {
	return {
		type: params.type,
		// School seasons: their rows are pro team season rows (the school's
		// tid), the national tournament the playoffs.
		college: params.level === "college" && !!g.get("collegeLevel"),
	};
};

type Most = {
	value: number;
	extra?: Record<string, unknown>;
};

// This assumes we add a value for defaultKey before we get any key that might not exist
class DefaultKeyMap<Key, Value> extends Map<Key, Value> {
	defaultKey: Key;

	constructor(defaultKey: Key) {
		super();

		this.defaultKey = defaultKey;
	}

	override get(key: Key) {
		if (!this.has(key)) {
			if (!this.has(this.defaultKey)) {
				throw new Error("No entry for defaultKey");
			}
			return super.get(this.defaultKey)!;
		}

		return super.get(key)!;
	}
}

export const getPlayoffsByConfBySeason = async () => {
	const currentSeason = g.get("season");
	const playoffsByConfBySeason = new DefaultKeyMap<number, ByConf>(
		currentSeason,
	);
	for (
		let season = g.get("startingSeason");
		season <= currentSeason;
		season++
	) {
		playoffsByConfBySeason.set(season, await getPlayoffsByConf(season));
	}

	return playoffsByConfBySeason;
};

// Every team season row of the level: the pros' from the database, or every
// school's (the season under way's from the cache too).
async function* teamSeasonRows(college: boolean) {
	if (college) {
		yield* await idb.merged.teamSeasons.getAll({ allSchools: true });
		return;
	}
	for await (const { value: ts } of idb.league.transaction("teamSeasons")
		.store) {
		// (Schools' seasons are the college side's lists.)
		if (!isSchoolTid(ts.tid)) {
			yield ts;
		}
	}
}

// A season's playoffs: the pros', or the national tournament (its round 0
// holds every school's seed).
const playoffSeriesOf = async (season: number, college: boolean) =>
	college
		? (await idb.merged.playoffSeries.getCollege(season)).find(
				(row) => row.college.kind === "ncaa",
			)
		: await idb.merged.playoffSeries.get(season);

// A team's name and logo the season of the row, or a school's.
const infoOf = async (ts: TeamSeason) => {
	if (isSchoolTid(ts.tid)) {
		const s = await idb.cache.schools.get(sidOfTid(ts.tid));
		return {
			abbrev: s?.abbrev ?? "",
			region: s?.region ?? "",
			name: s?.name ?? "",
			imgURL: s ? schoolLogo(s) : undefined,
			imgURLSmall: s?.imgURLSmall,
		};
	}
	const t = g.get("teamInfoCache")[ts.tid];
	return {
		abbrev: ts.abbrev ?? t?.abbrev,
		region: ts.region ?? t?.region,
		name: ts.name ?? t?.name,
		imgURL: ts.imgURL ?? t?.imgURL,
		imgURLSmall: ts.imgURLSmall ?? t?.imgURLSmall,
	};
};

const getMostXTeamSeasons = async ({
	filter,
	getValue,
	after,
	sortParams,
	college,
}: {
	filter?: (ts: TeamSeason) => boolean;
	getValue: (ts: TeamSeason, playoffsByConf: ByConf) => Most | undefined;
	after?: (most: Most) => Promise<Most> | Most;
	sortParams: OrderBySortParams;
	college: boolean;
}) => {
	const LIMIT = 100;
	const teamSeasonsAll: (TeamSeason & {
		winp: number;
		most: Most;
	})[] = [];

	const playoffsByConfBySeason = await getPlayoffsByConfBySeason();

	for await (const ts of teamSeasonRows(college)) {
		// (A school's row before it has played: not a season.)
		if (college && ts.won + ts.lost === 0) {
			continue;
		}
		if (filter !== undefined && !filter(ts)) {
			continue;
		}

		const playoffsByConf = playoffsByConfBySeason.get(ts.season);

		const most = getValue(ts, playoffsByConf);
		if (most === undefined) {
			continue;
		}

		teamSeasonsAll.push({
			...ts,
			winp: helpers.calcWinp(ts),
			most,
		});
		teamSeasonsAll.sort((a, b) => b.most.value - a.most.value);

		if (teamSeasonsAll.length > LIMIT) {
			teamSeasonsAll.pop();
		}
	}

	// "No Visible Team Ratings" hides every team's overall rating, so this page
	// has to honour it as well as No Visible Player Ratings - it was the last
	// list still printing one. Decided in the worker so the number never reaches
	// the client at all.
	// "Team Ratings Delay" then softens that per row rather than all at once:
	// this is a table of past seasons, and a season's rating becomes knowable
	// once it is old enough. In 2007 with a delay of 5, 2002 and everything
	// before it show their real ratings and 2003 onward stay blank.
	const ratingsSettings = {
		challengeNoRatings: g.get("challengeNoRatings"),
		hideTeamRatings: g.get("hideTeamRatings"),
		teamRatingsDelaySeasons: g.get("teamRatingsDelaySeasons"),
		season: g.get("season"),
	};

	const teamSeasons = [];
	for (const ts of teamSeasonsAll) {
		teamSeasons.push({
			tid: ts.tid,
			season: ts.season,
			// (A school's conference that season: its standings.)
			cid: college ? ts.cid : undefined,
			...(await infoOf(ts)),
			won: ts.won,
			lost: ts.lost,
			tied: ts.tied,
			otl: ts.otl,
			winp: ts.winp,
			standingsPts: team.evaluatePointsFormula(ts, {
				season: ts.season,
			}),
			ptsPct: team.ptsPct(ts),
			playoffRoundsWon: ts.playoffRoundsWon,
			seed: null as null | number,
			rank: 0,
			mov: 0,
			gp: 0,
			pts: 0,
			oppPts: 0,
			most: after ? await after(ts.most) : ts.most,
			// (Schools' ratings are on their own scale: none shown.)
			ovr:
				!college && teamOvrVisibleForSeason(ratingsSettings, ts.season)
					? ts.ovrEnd
					: undefined,
		});
	}

	// Add margin of victory, playoff seed
	for (const ts of teamSeasons) {
		const teamStats = await idb.merged.teamStats.getAll({
			tid: ts.tid,
			season: ts.season,
		});
		const row = teamStats.find((row) => !row.playoffs);
		if (row) {
			ts.mov = team.processStats(row, ["mov"], false, "perGame").mov;
			ts.gp = row.gp;
			ts.pts = row.pts;
			ts.oppPts = row.oppPts;

			// MovOrDiff is expecting this to be per game
			if (__SPORT === "basketball") {
				ts.pts /= row.gp;
				ts.oppPts /= row.gp;
			}
		}

		if (ts.playoffRoundsWon >= 0) {
			const playoffSeries = await playoffSeriesOf(ts.season, college);
			if (playoffSeries?.series[0]) {
				const matchups = playoffSeries.series[0];
				for (const matchup of matchups) {
					if (matchup.home.tid === ts.tid) {
						ts.seed = matchup.home.seed;
						break;
					} else if (matchup.away?.tid === ts.tid) {
						ts.seed = matchup.away.seed;
						break;
					}
				}
			}
		}
	}

	const ordered = orderBy(teamSeasons, ...sortParams);
	for (const [i, row] of ordered.entries()) {
		row.rank = i + 1;
	}

	return ordered;
};

export const getRoundsWonText = (ts: TeamSeason, playoffsByConf: ByConf) => {
	if (isSchoolTid(ts.tid)) {
		return schoolRoundsWonText(ts as any);
	}
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", ts.season).length;

	return helpers.roundsWonText({
		playoffRoundsWon: ts.playoffRoundsWon,
		numPlayoffRounds,
		playoffsByConf,
	});
};

const getRoundsWonTextUpper = (ts: TeamSeason, playoffsByConf: ByConf) => {
	return helpers.upperCaseFirstLetter(getRoundsWonText(ts, playoffsByConf));
};

// 0 = won championship, 1 = lost in finals, 2 = lost in semifinals, etc.
const getRoundsFromChamipionship = (ts: TeamSeason) => {
	if (isSchoolTid(ts.tid)) {
		return SCHOOL_TOURNEY_ROUNDS - ts.playoffRoundsWon;
	}
	const numPlayoffRounds = g.get("numGamesPlayoffSeries", ts.season).length;

	return numPlayoffRounds - ts.playoffRoundsWon;
};

export default defineView({
	id: "frivolitiesTeamSeasons",
	processInputs,
	load: async ({ inputs: { type, college }, updateEvents, prevInputs }) => {
		// In theory should update more frequently, but the list is potentially expensive to update and rarely changes
		if (
			updateEvents.has("firstRun") ||
			type !== prevInputs?.type ||
			college !== prevInputs?.college
		) {
			let filter: Parameters<typeof getMostXTeamSeasons>[0]["filter"];
			let getValue: Parameters<typeof getMostXTeamSeasons>[0]["getValue"];
			let after: Parameters<typeof getMostXTeamSeasons>[0]["after"];
			let sortParams: any;
			let title: string;
			let description: string | undefined;
			const extraCols: {
				key: string | [string, string] | [string, string, string];
				keySort?: string | [string, string] | [string, string, string];
				colName: string;
			}[] = [];

			const phase = g.get("phase");
			const season = g.get("season");

			const pointsFormula = college ? "" : g.get("pointsFormula");
			const usePts = pointsFormula !== "";

			const mostValue = (x: any) => x.most.value;

			if (type === "best_non_playoff") {
				title = college
					? "Best Non-Tournament Teams"
					: "Best Non-Playoff Teams";
				description = college
					? "These are the best seasons from schools that did not make the national tournament."
					: "These are the best seasons from teams that did not make the playoffs.";

				filter = (ts) =>
					ts.playoffRoundsWon < 0 &&
					(season > ts.season || phase > PHASE.PLAYOFFS);
				getValue = (ts) => {
					return { value: helpers.calcWinp(ts) };
				};
				sortParams = [
					[mostValue, "mov"],
					["desc", "desc"],
				];
			} else if (type === "worst_playoff") {
				title = college ? "Worst Tournament Teams" : "Worst Playoff Teams";
				description = college
					? "These are the worst seasons from schools that somehow made the national tournament."
					: "These are the worst seasons from teams that somehow made the playoffs.";
				extraCols.push(
					{
						key: "seed",
						colName: "Seed",
					},
					{
						key: ["most", "roundsWonText"],
						keySort: "playoffRoundsWon",
						colName: "Rounds Won",
					},
				);

				filter = (ts) =>
					ts.playoffRoundsWon >= 0 &&
					(season > ts.season || phase > PHASE.PLAYOFFS);
				getValue = (ts, playoffsByConf) => ({
					value: -helpers.calcWinp(ts),
					roundsWonText: getRoundsWonTextUpper(ts, playoffsByConf),
				});
				sortParams = [
					[mostValue, "mov"],
					["desc", "asc"],
				];
			} else if (type === "worst_finals") {
				title = college ? "Worst Title Game Teams" : "Worst Finals Teams";
				description = college
					? "These are the worst seasons from schools that somehow made the title game."
					: "These are the worst seasons from teams that somehow made the finals.";
				extraCols.push(
					{
						key: "seed",
						colName: "Seed",
					},
					{
						key: ["most", "roundsWonText"],
						keySort: "playoffRoundsWon",
						colName: "Rounds Won",
					},
				);

				filter = (ts) =>
					ts.playoffRoundsWon >= 0 &&
					(season > ts.season || phase > PHASE.PLAYOFFS);
				getValue = (ts, playoffsByConf) => {
					const roundsWonText = getRoundsWonTextUpper(ts, playoffsByConf);

					const roundsFromChampionship = getRoundsFromChamipionship(ts);
					if (roundsFromChampionship > 1) {
						// Must have at least made finals
						return;
					}
					return {
						value: -helpers.calcWinp(ts),
						roundsWonText,
					};
				};
				sortParams = [
					[mostValue, "mov"],
					["desc", "asc"],
				];
			} else if (type === "worst_champ") {
				title = "Worst Championship Teams";
				description = `These are the worst seasons from ${college ? "schools" : "teams"} that somehow won the title.`;
				extraCols.push({
					key: "seed",
					colName: "Seed",
				});

				filter = (ts) =>
					ts.playoffRoundsWon >= 0 &&
					(season > ts.season || phase > PHASE.PLAYOFFS);
				getValue = (ts) => {
					const roundsFromChampionship = getRoundsFromChamipionship(ts);
					if (roundsFromChampionship > 0) {
						// Must have won championship
						return;
					}
					return {
						value: -helpers.calcWinp(ts),
					};
				};
				sortParams = [
					[mostValue, "mov"],
					["desc", "asc"],
				];
			} else if (type === "best") {
				title = "Best Teams";
				extraCols.push(
					{
						key: "seed",
						colName: "Seed",
					},
					{
						key: ["most", "roundsWonText"],
						keySort: "playoffRoundsWon",
						colName: "Rounds Won",
					},
				);

				filter = (ts) => season > ts.season || phase > PHASE.PLAYOFFS;
				getValue = (ts, playoffsByConf) => ({
					value: helpers.calcWinp(ts),
					roundsWonText: getRoundsWonTextUpper(ts, playoffsByConf),
				});
				sortParams = [
					[mostValue, "mov"],
					["desc", "desc"],
				];
			} else if (type === "worst") {
				title = "Worst Teams";

				filter = (ts) => season > ts.season || phase > PHASE.PLAYOFFS;
				getValue = (ts) => ({
					value: -helpers.calcWinp(ts),
				});
				sortParams = [
					[mostValue, "mov"],
					["desc", "asc"],
				];
			} else if (type === "old_champ" || type === "young_champ") {
				title = `${
					type === "old_champ" ? "Oldest" : "Youngest"
				} Championship Teams`;
				description = `These are ${
					type === "old_champ" ? "oldest" : "youngest"
				} ${college ? "schools" : "teams"} that won the title.`;
				extraCols.push(
					{
						key: ["most", "avgAge"],
						colName: "AvgAge",
					},
					{
						key: "seed",
						colName: "Seed",
					},
				);

				filter = (ts) =>
					ts.avgAge !== undefined &&
					ts.playoffRoundsWon >= 0 &&
					(season > ts.season || phase > PHASE.PLAYOFFS);
				getValue = (ts) => {
					const roundsFromChampionship = getRoundsFromChamipionship(ts);
					if (roundsFromChampionship > 0) {
						// Must have won championship
						return;
					}

					const avgAge = ts.avgAge ?? 0;

					return {
						avgAge,
						value: type === "old_champ" ? avgAge : -avgAge,
					};
				};
				sortParams = [
					[mostValue, "winp"],
					["desc", "desc"],
				];
			} else {
				throw new Error(`Unknown type "${type}"`);
			}

			const teamSeasons = await getMostXTeamSeasons({
				filter,
				getValue,
				after,
				sortParams,
				college,
			});

			return {
				college,
				description,
				extraCols,
				teamSeasons,
				ties: college ? false : hasTies(Infinity),
				otl: college ? false : g.get("otl"),
				title,
				type,
				usePts,
			};
		}
	},
});
