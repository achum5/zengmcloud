import { schoolTid, sidOfTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeLine,
} from "../../common/collegeTypes.ts";
import type { Player, PlayerStatType } from "../../common/types.ts";
import { range } from "../../common/utils.ts";
import { getSchoolSeasons } from "../core/collegeLevel/read.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { collegePerOfRows } from "./collegeShared.ts";
import { schoolGpOf, seasonStatRows, totalsOf } from "./collegeStats.ts";
import {
	COLLEGE_LEADER_STATS,
	collegeRequirementFactors,
	getCategoriesAndStats,
	leadersAddFirstNameShort,
	playerMeetsCategoryRequirements,
	type GamesPlayedCache,
} from "./leaders.ts";

// YEARLY LEADERS and PROGRESSIVE LEADERS for the college level: the pro
// pages, fed the college stat lines (one a season, regular season and
// postseason together) instead of the pros'. A college career counts what
// a player did in college only.

const NUM_LEADERS = 10;

// The stats the college has leader boards for, in the pro order (PER worked
// out from the lines here).
const LEADER_STATS = new Set([...COLLEGE_LEADER_STATS, "per"]);
export const collegeLeaderStats = () =>
	getCategoriesAndStats()
		.categories.map((cat) => cat.stat)
		.filter((stat) => LEADER_STATS.has(stat));

type Entry = { pid: number; stat: number };

type SeasonData = {
	season: number;
	rows: CollegeLine[];
	schoolGp: Map<number, number>;
	maxGp: number;
	perOf: ReturnType<typeof collegePerOfRows>;
};

// Every season the college has stat lines for, oldest first.
async function* collegeSeasonsData() {
	for (const season of range(g.get("startingSeason"), g.get("season") + 1)) {
		const rows = await seasonStatRows(season);
		if (rows.length === 0) {
			continue;
		}
		const schoolGp = schoolGpOf(await getSchoolSeasons(season));
		const data: SeasonData = {
			season,
			rows: rows.filter((row) => row.gp > 0),
			schoolGp,
			maxGp: Math.max(0, ...schoolGp.values()),
			perOf: collegePerOfRows(rows),
		};
		yield data;
	}
}

const setup = (stat: string, statType: PlayerStatType) => {
	const cat = getCategoriesAndStats(stat).categories[0]!;
	const stats = [
		...new Set([cat.stat, "gp", "min", ...Object.keys(cat.minStats ?? {})]),
	].filter((key) => key !== "per");
	const better = (a: number, b: number | undefined) =>
		b === undefined || (cat.sortAscending ? a < b : a > b);
	const requirementFactors = collegeRequirementFactors();

	const qualifies = ({
		career,
		firstSeason,
		playerStats,
		season,
	}: {
		career: boolean;
		firstSeason: number;
		playerStats: Record<string, any>;
		season: SeasonData;
	}) =>
		playerMeetsCategoryRequirements({
			career,
			cat,
			// A season's games: the school's, or for a college career up to four
			// seasons of the most games anyone played (as the pros count a
			// career).
			gamesPlayedCache: {
				get: (_season: number, _type: unknown, tid: number, career: boolean) =>
					career
						? season.maxGp * Math.min(1 + season.season - firstSeason, 4)
						: (season.schoolGp.get(sidOfTid(tid)) ?? 0),
			} as unknown as GamesPlayedCache,
			p: undefined,
			playerStats,
			requirementFactors,
			seasonType: "regularSeason",
			season: season.season,
			statType,
		});

	// A stat line's numbers: totals (gp and COLLEGE_BOX_STATS), and minutes
	// times PER for a career's PER.
	const statsOf = (
		totals: Record<string, number>,
		per: number,
		sid: number,
	): Record<string, any> => ({
		...processPlayerStats(totals as any, stats, statType),
		per,
		tid: schoolTid(sid),
	});

	return { better, cat, qualifies, statsOf };
};

// Names and the rest, for the leaders found.
const leaderInfo = async (pids: Iterable<number>) => {
	const players = await idb.merged.players.getAll({ pids: [...new Set(pids)] });
	const byPid = new Map(players.map((p) => [p.pid, p]));
	return (entry: Entry, season?: number) => {
		const p = byPid.get(entry.pid) as Player | undefined;
		if (!p) {
			return;
		}
		const ratings =
			season === undefined
				? undefined
				: p.ratings.findLast((row) => row.season <= season);
		return {
			hof: p.hof === 1,
			jerseyNumber: undefined,
			key: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			pid: p.pid,
			skills: ratings?.skills,
			stat: entry.stat,
			userTeam: false,
			watch: p.watch ?? 0,
		};
	};
};

const awardsSeasons = async () =>
	new Set(
		await idb.merged.collegeAwards.getAll(undefined, {
			map: (row) => row.season,
		}),
	);

export const collegeLeadersYears = async ({
	stat,
	statType,
}: {
	stat: string;
	statType: PlayerStatType;
}) => {
	const { better, qualifies, statsOf } = setup(stat, statType);

	const bySeason: { season: number; leaders: Entry[] }[] = [];
	let firstSeason: number | undefined;
	for await (const data of collegeSeasonsData()) {
		firstSeason ??= data.season;
		const leaders: Entry[] = [];
		for (const row of data.rows) {
			const { line, totals } = totalsOf(row);
			const playerStats = statsOf(totals, data.perOf(line), row.sid);
			const value = playerStats[stat];
			if (typeof value !== "number") {
				continue;
			}
			const last = leaders.at(-1)?.stat;
			if (
				last !== undefined &&
				leaders.length >= NUM_LEADERS &&
				!better(value, last)
			) {
				continue;
			}
			if (
				!qualifies({ career: false, firstSeason, playerStats, season: data })
			) {
				continue;
			}
			leaders.push({ pid: row.pid, stat: value });
			leaders.sort((a, b) => (better(a.stat, b.stat) ? -1 : 1));
			leaders.length = Math.min(leaders.length, NUM_LEADERS);
		}
		if (leaders.length > 0) {
			bySeason.push({ season: data.season, leaders });
		}
	}

	const info = await leaderInfo(
		bySeason.flatMap((row) => row.leaders.map((entry) => entry.pid)),
	);
	const linked = await awardsSeasons();
	const allLeaders = bySeason.toReversed().map((row) => ({
		season: row.season,
		linkSeason: linked.has(row.season),
		leaders: row.leaders.flatMap((entry) => {
			const leader = info(entry);
			return leader ? [leader] : [];
		}),
	}));

	return {
		allLeaders: leadersAddFirstNameShort(allLeaders),
		college: true,
		playoffs: "regularSeason" as const,
		stat,
		statType,
		stats: collegeLeaderStats(),
	};
};

export const collegeLeadersProgressive = async ({
	stat,
	statType,
}: {
	stat: string;
	statType: PlayerStatType;
}) => {
	const { better, qualifies, statsOf } = setup(stat, statType);
	const best = (a: Entry | undefined, b: Entry | undefined) =>
		a === undefined ? b : b === undefined || better(a.stat, b.stat) ? a : b;

	// Each player's college career so far: totals, and minutes times PER.
	const careers = new Map<
		number,
		{ totals: Record<string, number>; perMin: number; sid: number }
	>();
	// Last season's players' career values: once a player's career is over,
	// his stands.
	let prevActive = new Map<number, Entry | undefined>();
	let finished: Entry | undefined;

	const rows: {
		season: number;
		yearByYear: Entry | undefined;
		active: Entry | undefined;
		career: Entry | undefined;
	}[] = [];
	let firstSeason: number | undefined;
	for await (const data of collegeSeasonsData()) {
		firstSeason ??= data.season;
		let yearByYear: Entry | undefined;
		let active: Entry | undefined;
		const activeNow = new Map<number, Entry | undefined>();
		for (const row of data.rows) {
			const { line, totals } = totalsOf(row);
			const per = data.perOf(line);

			// This season.
			const playerStats = statsOf(totals, per, row.sid);
			const value = playerStats[stat];
			if (
				typeof value === "number" &&
				better(value, yearByYear?.stat) &&
				qualifies({ career: false, firstSeason, playerStats, season: data })
			) {
				yearByYear = { pid: row.pid, stat: value };
			}

			// His career through this season.
			const career = careers.get(row.pid) ?? {
				totals: { gp: 0, ba: 0 } as Record<string, number>,
				perMin: 0,
				sid: row.sid,
			};
			career.totals.gp = (career.totals.gp ?? 0) + line.gp;
			for (const key of COLLEGE_BOX_STATS) {
				career.totals[key] = (career.totals[key] ?? 0) + line[key];
			}
			career.perMin += per * line.min;
			career.sid = row.sid;
			careers.set(row.pid, career);
			const min = career.totals.min ?? 0;
			const careerStats = statsOf(
				career.totals,
				min > 0 ? career.perMin / min : 0,
				row.sid,
			);
			const careerValue = careerStats[stat];
			let entry: Entry | undefined;
			if (
				typeof careerValue === "number" &&
				qualifies({
					career: true,
					firstSeason,
					playerStats: careerStats,
					season: data,
				})
			) {
				entry = { pid: row.pid, stat: careerValue };
				active = best(entry, active);
			}
			activeNow.set(row.pid, entry);
		}

		for (const [pid, entry] of prevActive) {
			if (!activeNow.has(pid)) {
				finished = best(entry, finished);
			}
		}
		prevActive = activeNow;

		if (yearByYear) {
			rows.push({
				season: data.season,
				yearByYear,
				active,
				career: best(active, finished),
			});
		}
	}

	const info = await leaderInfo(
		rows.flatMap((row) =>
			[row.yearByYear, row.active, row.career].flatMap((entry) =>
				entry ? [entry.pid] : [],
			),
		),
	);
	const linked = await awardsSeasons();

	type Leader = NonNullable<ReturnType<typeof info>>;
	let runningLeader: Leader | undefined;
	const counts = new Map<number, number>();
	const allLeaders = rows.map((row) => {
		const yearByYear = info(row.yearByYear!, row.season);
		if (
			yearByYear &&
			(runningLeader === undefined ||
				better(yearByYear.stat, runningLeader.stat))
		) {
			runningLeader = yearByYear;
		}
		const count = yearByYear
			? (counts.get(yearByYear.pid) ?? 0) + 1
			: undefined;
		if (yearByYear && count !== undefined) {
			counts.set(yearByYear.pid, count);
		}
		const withoutSkills = (entry: Entry | undefined) => {
			const leader = entry ? info(entry) : undefined;
			return leader ? { ...leader, skills: undefined } : undefined;
		};
		return {
			season: row.season,
			linkSeason: linked.has(row.season),
			yearByYear:
				yearByYear && count !== undefined
					? { ...yearByYear, count }
					: undefined,
			active: withoutSkills(row.active),
			career: withoutSkills(row.career),
			singleSeason: runningLeader,
		};
	});

	// First names shortened where that's still clear, as the pro page does.
	const categories = [
		"yearByYear",
		"active",
		"career",
		"singleSeason",
	] as const;
	const shortened = addFirstNameShort(
		allLeaders.flatMap((row) =>
			categories.flatMap((category) => (row[category] ? [row[category]] : [])),
		),
	);
	let i = 0;
	const out = allLeaders.map((row) => {
		const copy: Record<string, unknown> = { ...row };
		for (const category of categories) {
			if (row[category]) {
				copy[category] = shortened[i];
				i += 1;
			}
		}
		return copy as typeof row & {
			[K in (typeof categories)[number]]: (typeof shortened)[number] &
				NonNullable<(typeof row)[K]>;
		};
	});

	return {
		allLeaders: out,
		college: true,
		playoffs: "regularSeason" as const,
		stat,
		statType,
		stats: collegeLeaderStats(),
	};
};
