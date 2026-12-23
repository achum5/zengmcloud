import {
	collegeDayDate,
	isSchoolTid,
	schoolTid,
} from "../../common/college.ts";
import { pollRanks } from "../../common/collegeTypes.ts";
import type { HeadToHead, LiveShown } from "../../common/types.ts";
import {
	collegeEfficiency,
	effGameOf,
} from "../core/collegeLevel/efficiency.ts";
import {
	collegeNightsDated,
	shownCollegeDay,
} from "../core/collegeLevel/proDays.ts";
import { schoolPollsShown } from "../core/collegeLevel/ranks.ts";
import { getCollegeGameDays } from "../core/collegeLevel/read.ts";
import { addRegularSeasonGame } from "../core/headToHead/addGame.ts";
import { team } from "../core/index.ts";
import { getClinchedPlayoffsShown } from "../core/team/updateClinchedPlayoffs.ts";
import { idb } from "../db/index.ts";
import { gameResult, type GameResult } from "./gameResult.ts";
import {
	computeStrengthOfSchedule,
	gamesToCome,
	strengthOf,
} from "./getStrengthOfSchedule.ts";
import { formatAtsRecord, getTeamAtsRecords } from "./getTeamAtsRecords.ts";
import {
	formatOver500Record,
	getTeamOver500Records,
} from "./getTeamOver500Records.ts";
import { g, helpers } from "./index.ts";
import {
	countsInRecord,
	emptyDelta,
	getLiveGate,
	recordDeltas,
	streakAndLastTen,
	teamResultsNewestFirst,
} from "./liveGameGate.ts";
import { getLiveShown } from "./liveGameShown.ts";
import type { AsOf } from "./orderTeams.ts";
import {
	getStandingsGroups,
	getStandingsTeams,
	rankStandings,
	standingsRow,
	type StandingsTeam,
} from "./standingsTable.ts";

// THE STANDINGS AS THEY WERE ON ANY NIGHT OF A SEASON, for the Standings
// page's slider. A season's rows only say how it stands now (or ended), so an
// earlier night's records are added up again from the results of its games
// through that night, and everything else on the page - the order and its
// tiebreakers, the clinch marks, the games left - from those records, by the
// same code as today's (standingsTable.ts).

// A night the slider stops at.
export type StandingsNight = {
	// The last day whose games count.
	through: number;
	// As it's shown: its date, or the day's number in a league without dates.
	day: number;
	date?: string;
};

type Record_ = Pick<
	StandingsTeam["seasonAttrs"],
	"won" | "lost" | "tied" | "otl"
>;
type TeamRecord = { tid: number; seasonAttrs: Record_ };

const inStandings = (game: GameResult) =>
	countsInRecord(game) && game.teams[0].tid >= 0 && game.teams[1].tid >= 0;

// A season's nights, first to last, if every game in its records is still
// saved with its day (old box scores can be deleted): without them all, an
// earlier night's records can't be added up.
export const standingsNights = (
	teams: readonly TeamRecord[],
	results: readonly GameResult[],
): StandingsNight[] | undefined => {
	const played = new Map<number, number>();
	const nights = new Map<number, StandingsNight>();
	for (const game of results) {
		if (!inStandings(game)) {
			continue;
		}
		if (game.day === undefined) {
			return;
		}
		for (const { tid } of game.teams) {
			played.set(tid, (played.get(tid) ?? 0) + 1);
		}
		if (!nights.has(game.day)) {
			nights.set(game.day, {
				through: game.day,
				day: game.day,
				date: game.date,
			});
		}
	}
	if (
		teams.some(
			(t) => (played.get(t.tid) ?? 0) < helpers.getTeamSeasonGp(t.seasonAttrs),
		)
	) {
		return;
	}
	return [...nights.values()].sort((a, b) => a.through - b.through);
};

// The same for the schools, by counting their games: a season is some 6,000
// of them, read only once a night is asked for.
export const collegeStandingsNights = async (
	season: number,
	teams: readonly TeamRecord[],
): Promise<StandingsNight[] | undefined> => {
	const gamesOn = await getCollegeGameDays(season);
	if (season === g.get("season")) {
		for (const game of (await getLiveGate()).games.values()) {
			if (isSchoolTid(game.teams[0].tid) && game.day !== undefined) {
				gamesOn.set(game.day, (gamesOn.get(game.day) ?? 0) - 1);
			}
		}
	}
	let saved = 0;
	const nights = new Map<number, StandingsNight>();
	const dated = collegeNightsDated(season);
	for (const [night, numGames] of [...gamesOn].sort((a, b) => a[0] - b[0])) {
		saved += numGames;
		if (numGames > 0) {
			// (Without dates, a day shown can have several nights.)
			const day = shownCollegeDay(season, night);
			nights.set(day, {
				through: night,
				day,
				date: dated ? collegeDayDate(season, night) : undefined,
			});
		}
	}
	const inRecords =
		teams.reduce((sum, t) => sum + helpers.getTeamSeasonGp(t.seasonAttrs), 0) /
		2;
	return saved < inRecords ? undefined : [...nights.values()];
};

// The season on the page, kept while the slider moves over it.
type SeasonKept = {
	key: string;
	// Oldest first.
	results: GameResult[];
	teams: StandingsTeam[];
	groups: Awaited<ReturnType<typeof getStandingsGroups>>;
	toCome: Awaited<ReturnType<typeof gamesToCome>>;
	liveShown: LiveShown | undefined;
	// College: its games as the efficiency ratings read them.
	effGames: ReturnType<typeof effGameOf>[] | undefined;
};
let kept: { key: string; season: Promise<SeasonKept> } | undefined;

const keyOf = (season: number, college: boolean) =>
	`${g.get("lid")}:${season}:${college}`;

const readSeason = async (
	season: number,
	college: boolean,
	page?: { results: readonly GameResult[]; teams: StandingsTeam[] },
): Promise<SeasonKept> => {
	const current = season === g.get("season");
	const liveShown = current ? await getLiveShown() : undefined;
	let results: GameResult[];
	let effGames: SeasonKept["effGames"];
	if (page) {
		results = page.results.filter(inStandings).map(gameResult);
	} else if (college) {
		const games = await idb.merged.games.getAll(
			{ collegeSeason: season },
			{
				map: (game) => ({ result: gameResult(game), eff: effGameOf(game) }),
			},
		);
		const shown = games.filter(({ result }) => !liveShown?.hides(result.gid));
		results = shown.map(({ result }) => result).filter(inStandings);
		effGames = shown.map(({ eff }) => eff);
	} else {
		const { hidden } = current
			? await getLiveGate()
			: { hidden: new Set<number>() };
		results = (await idb.merged.games.getAll({ season }))
			.filter((game) => !hidden.has(game.gid) && inStandings(game))
			.map(gameResult);
	}
	return {
		key: keyOf(season, college),
		results: results.sort((a, b) => a.day! - b.day! || a.gid - b.gid),
		teams: page?.teams ?? (await getStandingsTeams(season, college, liveShown)),
		groups: await getStandingsGroups(season, college),
		// (Who meets in a college postseason isn't known on an earlier night.)
		toCome: (await gamesToCome(season, college)).filter(
			(game) => !game.postseason,
		),
		liveShown,
		effGames,
	};
};

// The page was drawn (again): what it read, so the slider needn't. (No
// results: the schools', to be read when a night is asked for.)
export const keepStandingsSeason = (
	season: number,
	college: boolean,
	page: { results: readonly GameResult[]; teams: StandingsTeam[] } | undefined,
) => {
	const key = keyOf(season, college);
	kept = page ? { key, season: readSeason(season, college, page) } : undefined;
	// (Reported to whoever asks for a night.)
	kept?.season.catch(() => {});
};

const getSeason = async (season: number, college: boolean) => {
	const key = keyOf(season, college);
	if (kept?.key !== key) {
		kept = { key, season: readSeason(season, college) };
	}
	const asked = kept;
	try {
		return await asked.season;
	} catch (error) {
		if (kept === asked) {
			kept = undefined;
		}
		throw error;
	}
};

export const standingsThrough = async ({
	season,
	through,
	college,
	cid,
}: {
	season: number;
	// StandingsNight's.
	through: number;
	college: boolean;
	// The college conference shown (its page has just the one).
	cid?: number;
}) => {
	const { results, teams, groups, toCome, liveShown, effGames } =
		await getSeason(season, college);
	const current = season === g.get("season");
	const otl = !!g.get("otl", season);

	const played = results.filter((game) => game.day! <= through);
	const later = results.filter((game) => game.day! > through && !game.playoffs);
	const remaining = [
		...later.map(({ teams: [home, away] }) => ({
			homeTid: home.tid,
			awayTid: away.tid,
		})),
		...toCome,
	];

	const divByTid = new Map(teams.map((t) => [t.tid, t.seasonAttrs.did]));
	const confByTid = new Map(teams.map((t) => [t.tid, t.seasonAttrs.cid]));
	const recordOptions = { otlSetting: otl, divByTid, confByTid };
	const records = recordDeltas(played, recordOptions);
	// (A school's postseason games are in its record, but not in its regular
	// season's points per game.)
	const totals = college
		? recordDeltas(
				played.filter((game) => !game.playoffs),
				recordOptions,
			)
		: records;

	// Conferences whose tournament was seeded by then: their regular season
	// was over.
	const stillPlaying = new Set(
		remaining.flatMap(({ homeTid, awayTid }) => [
			confByTid.get(homeTid),
			confByTid.get(awayTid),
		]),
	);

	const asOfTeams = teams.map((t): StandingsTeam => {
		const {
			gp: _gp,
			pts: _pts,
			oppPts: _oppPts,
			...record
		} = records.get(t.tid) ?? emptyDelta();
		const { gp, pts, oppPts } = totals.get(t.tid) ?? emptyDelta();
		const seasonAttrs = {
			...t.seasonAttrs,
			...record,
			winp: helpers.calcWinp(record),
			pts: team.evaluatePointsFormula(record, { season }),
			ptsPct: team.ptsPct({ ...record, season }),
			clinchedPlayoffs: undefined,
			// (As text, the way getFormattedAll hands them over.)
			...(streakAndLastTen(
				cid === undefined || t.seasonAttrs.cid === cid
					? teamResultsNewestFirst(played, t.tid, new Set(), otl)
					: [],
			) as unknown as Pick<StandingsTeam["seasonAttrs"], "streak" | "lastTen">),
		};
		if (college && stillPlaying.has(t.seasonAttrs.cid)) {
			delete seasonAttrs.confSeed;
		}
		return {
			...t,
			seasonAttrs,
			stats: {
				...t.stats,
				gp,
				pts: gp > 0 ? pts / gp : 0,
				oppPts: gp > 0 ? oppPts / gp : 0,
			},
		};
	});

	if (!college) {
		const gamesLeft = new Map<number, number>();
		for (const tid of remaining.flatMap((x) => [x.homeTid, x.awayTid])) {
			gamesLeft.set(tid, (gamesLeft.get(tid) ?? 0) + 1);
		}
		const marks = await getClinchedPlayoffsShown(
			asOfTeams,
			gamesLeft,
			current ? undefined : season,
		);
		for (const [i, t] of asOfTeams.entries()) {
			t.seasonAttrs.clinchedPlayoffs = marks?.[i];
		}
	}

	const atsRecords = college
		? undefined
		: await getTeamAtsRecords(season, played);
	const over500Records = college
		? undefined
		: await getTeamOver500Records(season, played);
	const sosByTid = computeStrengthOfSchedule(
		remaining,
		strengthOf(asOfTeams.map((t) => ({ tid: t.tid, ...t.seasonAttrs }))),
	);
	// (The poll out before the next day. Only this season keeps its polls.)
	const ranks = college
		? pollRanks(schoolPollsShown(liveShown), season, through + 1)
		: undefined;
	const top25Ranks = new Map(
		[...(ranks ?? [])].map(([sid, rank]) => [schoolTid(sid), rank]),
	);

	const rows = asOfTeams.map((t) =>
		standingsRow(t, {
			ats: formatAtsRecord(atsRecords?.get(t.tid)),
			over500: formatOver500Record(over500Records?.get(t.tid)),
			sos: sosByTid.get(t.tid),
			top25: top25Ranks.get(t.tid),
		}),
	);

	const headToHead: HeadToHead = { season, regularSeason: {}, playoffs: {} };
	for (const { teams: sides, overtimes, playoffs } of played) {
		if (!playoffs) {
			const [home, away] = sides;
			addRegularSeasonGame(
				headToHead,
				{
					tids: [home.tid, away.tid],
					pts: [home.pts, away.pts],
					sPts:
						home.sPts === undefined || away.sPts === undefined
							? undefined
							: [home.sPts, away.sPts],
					overtime: overtimes > 0,
				},
				otl,
			);
		}
	}
	const asOf: AsOf = {
		headToHead,
		efficiencyMargins: async () => {
			const { ratings } = await collegeEfficiency(
				season,
				through,
				undefined,
				effGames,
			);
			return new Map([...ratings].map(([tid, r]) => [tid, r.o - r.d]));
		},
	};

	const { rankingGroups, showTiebreakers } = await rankStandings(rows, {
		...groups,
		asOf,
		cid,
		college,
		season,
	});
	return {
		rankingGroups: {
			...rankingGroups,
			// (Not on the college page.)
			league: college ? [[]] : rankingGroups.league,
		},
		showTiebreakers,
	};
};
