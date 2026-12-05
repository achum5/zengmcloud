import { schoolTid, sidOfTid } from "../../common/college.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";
import {
	COLLEGE_BOX_STATS,
	type SchoolSeason,
} from "../../common/collegeTypes.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { maxBy, orderBy, type OrderBySortParams } from "../../common/utils.ts";
import { player } from "../core/index.ts";
import { getSchoolSeasons, getSchools } from "../core/collegeLevel/read.ts";
import { NUM_GAMES } from "../core/collegeLevel/schedule.ts";
import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import addFirstNameShort from "../util/addFirstNameShort.ts";
import { processPlayerStats } from "../util/processPlayerStats.ts";
import { COLLEGE_HOF_STATS } from "./collegeHallOfFame.ts";
import { collegePerOfRows } from "./collegeShared.ts";
import { firstCollegeSeason, seasonStatRows } from "./collegeStats.ts";
import { coarsenMostForDisplay } from "./most.ts";

// FRIVOLITIES' PLAYER RANKINGS for the college level (frivolities/most/
// <type>/college): BBGM's lists that mean something in college, on college
// careers - a season's worth is its PER times its minutes, as the College
// Hall of Fame weighs a best season - plus recruiting's busts and steals in
// place of the draft's. The pros' page shape (most.ts): best season and
// career lines, his schools where a pro has teams.

const POY = "College Player of the Year";
const LIMIT = 100;
// (PER is worked out here.)
const BOX_STATS = COLLEGE_HOF_STATS.filter((stat) => stat !== "per");
// A national champion's rounds won (SchoolSeason).
const CHAMPION = 6;

type Most = {
	value: number;
	extra?: {
		bestSeasonOverride?: number;
		season?: number;
		tid?: number;
		abbrev?: string;
	} & Record<string, unknown>;
};

type SeasonLine = {
	season: number;
	sid: number;
	gp: number;
	min: number;
	per: number;
	value: number;
	totals: Record<string, number>;
};

// A player's college career, from his stat lines.
type Career = {
	lines: SeasonLine[];
	value: number;
	gp: number;
	min: number;
	perMin: number;
	// Seasons on a national champion, and in the national tournament.
	titles: number;
	tourneys: number;
};

type ExtraCol = {
	key: string | [string, string] | [string, string, string];
	colName: string;
};

type List = {
	title: string;
	description: string;
	extraCols?: ExtraCol[];
	filter?: (p: Player, c: Career) => boolean;
	getValue: (p: Player, c: Career) => Most | Most[] | undefined;
	sortParams?: OrderBySortParams;
	// Lists of ratings: retired players only under "no visible ratings".
	ratings?: boolean;
};

const fuzzOvr = (row: Player["ratings"][number]) =>
	player.fuzzRating(row.ovr, row.fuzz);

const ratingsIn = (p: Player, season: number) =>
	p.ratings.find((row) => row.season === season);

// His college seasons' ratings, oldest first.
const collegeRatings = (p: Player, c: Career) => {
	const seasons = new Set(c.lines.map((line) => line.season));
	const seen = new Set<number>();
	return p.ratings.filter((row) => {
		if (!seasons.has(row.season) || seen.has(row.season)) {
			return false;
		}
		seen.add(row.season);
		return true;
	});
};

const schoolOf = (c: Career, season: number) =>
	c.lines.find((line) => line.season === season)?.sid;

const careerOver = (p: Player) => p.tid !== PLAYER.COLLEGE;

const careerValue = (_p: Player, c: Career) => ({ value: c.value });

const awardAges = (p: Player, c: Career, oldest: boolean) =>
	p.awards
		.filter((award) => award.type === POY)
		.flatMap((award) => {
			const sid = schoolOf(c, award.season);
			const ratings = ratingsIn(p, award.season);
			if (sid === undefined || !ratings) {
				return [];
			}
			const age = award.season - p.born.year;
			return {
				value: oldest ? age : -age,
				extra: {
					age,
					bestSeasonOverride: award.season,
					ovr: fuzzOvr(ratings),
					tid: schoolTid(sid),
				},
			};
		});

const SEASON_COL: ExtraCol = {
	key: ["most", "extra", "bestSeasonOverride"],
	colName: "Season",
};
const AGE_COL: ExtraCol = { key: ["most", "extra", "age"], colName: "Age" };
const SCHOOL_COL: ExtraCol = { key: ["most", "extra"], colName: "Team" };
const OVR_COL: ExtraCol = { key: ["most", "extra", "ovr"], colName: "Ovr" };
const STARS_COL: ExtraCol = {
	key: ["most", "extra", "stars"],
	colName: "Stars",
};

const byValueThenOvr: OrderBySortParams = [
	[(x: any) => x.most.value, (x: any) => x.most.extra.ovr],
	["desc", "desc"],
];

const LISTS: Record<string, List> = {
	recruit_busts: {
		title: "Biggest Recruiting Busts",
		description:
			"These are the five-star recruits who had the worst college careers.",
		extraCols: [STARS_COL, SCHOOL_COL],
		filter: (p) => careerOver(p) && p.school?.stars === 5,
		getValue: (p, c) => {
			const first = c.lines[0]!;
			return {
				value: -c.value,
				extra: {
					stars: p.school?.stars,
					tid: schoolTid(first.sid),
					season: first.season,
				},
			};
		},
	},
	recruit_steals: {
		title: "Biggest Recruiting Steals",
		description:
			"These are the one- and two-star or unranked recruits who had the best college careers.",
		extraCols: [STARS_COL, SCHOOL_COL],
		filter: (p) => (p.school?.stars ?? 0) <= 2,
		getValue: (p, c) => {
			const first = c.lines[0]!;
			return {
				value: c.value,
				extra: {
					stars: p.school?.stars ?? "-",
					tid: schoolTid(first.sid),
					season: first.season,
				},
			};
		},
	},
	no_ring: {
		title: "Best Players Without a Title",
		description:
			"These are the best college players who never won a national title.",
		filter: (_p, c) => c.titles === 0,
		getValue: careerValue,
	},
	no_mvp: {
		title: "Best Players Without a Player of the Year",
		description:
			"These are the best college players who never won a Player of the Year award.",
		filter: (p) => p.awards.every((award) => award.type !== POY),
		getValue: careerValue,
	},
	progs: {
		title: "Best Progs",
		description:
			"These are the players who had the biggest single season increases in ovr rating in college.",
		extraCols: [
			SEASON_COL,
			AGE_COL,
			{ key: ["most", "value"], colName: "Prog" },
		],
		ratings: true,
		getValue: (p, c) => {
			const rows = collegeRatings(p, c);
			return rows.flatMap((row, i) => {
				const prev = rows[i - 1];
				if (!prev || prev.season !== row.season - 1) {
					return [];
				}
				const prevOvr = fuzzOvr(prev);
				return {
					value: fuzzOvr(row) - prevOvr,
					extra: {
						bestSeasonOverride: row.season,
						age: row.season - p.born.year,
						progFrom: prevOvr,
					},
				};
			});
		},
	},
	rookies: {
		title: "Best Freshmen",
		description: "These are the players who had the best freshman seasons.",
		extraCols: [
			SEASON_COL,
			AGE_COL,
			{ key: ["most", "extra", "rookieOvr"], colName: "Rookie Ovr" },
		],
		getValue: (p, c) => {
			const line = c.lines[0]!;
			if (p.school?.year0 !== line.season) {
				// (A transfer from outside, or a class that started before the
				// schools did.)
				return;
			}
			const ratings = ratingsIn(p, line.season);
			return {
				value: line.value,
				extra: {
					tid: schoolTid(line.sid),
					bestSeasonOverride: line.season,
					age: line.season - p.born.year,
					rookieOvr: ratings ? fuzzOvr(ratings) : undefined,
				},
			};
		},
	},
	progs_career: {
		title: "Career Progs",
		description:
			"These are the players who had the biggest improvements from their first college season to their college peak, by ovr rating.",
		extraCols: [
			{ key: ["most", "extra", "season"], colName: "Season" },
			AGE_COL,
			{ key: ["most", "value"], colName: "Prog" },
		],
		ratings: true,
		getValue: (p, c) => {
			const rows = collegeRatings(p, c);
			if (rows.length < 2) {
				return;
			}
			const ovr0 = fuzzOvr(rows[0]!);
			const peak = maxBy(rows.slice(1), fuzzOvr)!;
			return {
				value: fuzzOvr(peak) - ovr0,
				extra: {
					season: peak.season,
					age: peak.season - p.born.year,
					progFrom: ovr0,
				},
			};
		},
	},
	hall_of_good: {
		title: "Hall of Good",
		description:
			"These are the best players whose college careers are over who did not make the College Hall of Fame.",
		filter: (p) =>
			careerOver(p) && !(g.get("collegeHof") ?? []).includes(p.pid),
		getValue: careerValue,
	},
	hall_of_shame: {
		title: "Hall of Shame",
		description:
			"These are the worst college players who actually got enough playing time to show it.",
		getValue: (p, c) => {
			if (c.min > NUM_GAMES * 40 && (careerOver(p) || c.lines.length >= 3)) {
				return { value: -c.perMin / c.min };
			}
		},
	},
	games_no_playoffs: {
		title: "Most Games, No Tournament",
		description:
			"These are the players who played the most college games while never making the national tournament.",
		filter: (_p, c) => c.tourneys === 0,
		getValue: (_p, c) => ({ value: c.gp }),
	},
	teams: {
		title: "Most Schools",
		description: "These are the players who played for the most schools.",
		extraCols: [{ key: ["most", "value"], colName: "# Teams" }],
		getValue: (_p, c) => {
			const sids = new Set(c.lines.map((line) => line.sid));
			return sids.size > 1 ? { value: sids.size } : undefined;
		},
	},
	one_team: {
		title: "Most Years at One School",
		description:
			"These are the players who played the most seasons for a single school.",
		extraCols: [
			{ key: ["most", "value"], colName: "# Seasons" },
			{ key: ["most", "extra", "gp"], colName: "stat:gp" },
			SCHOOL_COL,
		],
		getValue: (_p, c) => {
			let best: { seasons: number; gp: number; sid: number } | undefined;
			for (const [sid, lines] of Map.groupBy(c.lines, (line) => line.sid)) {
				const gp = lines.reduce((sum, line) => sum + line.gp, 0);
				if (
					!best ||
					lines.length > best.seasons ||
					(lines.length === best.seasons && gp > best.gp)
				) {
					best = { seasons: lines.length, gp, sid };
				}
			}
			return best
				? {
						// (Games break ties.)
						value: best.seasons + best.gp / 1e4,
						extra: { gp: best.gp, tid: schoolTid(best.sid) },
					}
				: undefined;
		},
	},
	oldest: {
		title: "Oldest to Play in a Game",
		description:
			"These are the oldest players who ever played in a college game.",
		extraCols: [
			{ key: ["most", "value"], colName: "Age" },
			{ key: ["most", "extra", "season"], colName: "Season" },
			SCHOOL_COL,
			OVR_COL,
		],
		sortParams: byValueThenOvr,
		getValue: (p, c) => {
			const line = c.lines.at(-1)!;
			const ratings = ratingsIn(p, line.season);
			return {
				value: line.season - p.born.year,
				extra: {
					season: line.season,
					ovr: ratings ? fuzzOvr(ratings) : undefined,
					tid: schoolTid(line.sid),
				},
			};
		},
	},
	oldest_mvp: {
		title: "Oldest Players of the Year",
		description:
			"These are the oldest players who won a college Player of the Year award.",
		extraCols: [AGE_COL, SCHOOL_COL, OVR_COL],
		sortParams: byValueThenOvr,
		getValue: (p, c) => awardAges(p, c, true),
	},
	youngest_mvp: {
		title: "Youngest Players of the Year",
		description:
			"These are the youngest players who won a college Player of the Year award.",
		extraCols: [AGE_COL, SCHOOL_COL, OVR_COL],
		sortParams: byValueThenOvr,
		getValue: (p, c) => awardAges(p, c, false),
	},
};

export const COLLEGE_MOST_TYPES = Object.keys(LISTS);

// Every college career, from every season's stat lines.
const collegeCareers = async () => {
	const careers = new Map<number, Career>();
	for (let season = firstCollegeSeason(); season <= g.get("season"); season++) {
		const rows = await seasonStatRows(season);
		if (rows.length === 0) {
			continue;
		}
		const perOf = collegePerOfRows(rows);
		const schoolSeasons = new Map<number, SchoolSeason>(
			(await getSchoolSeasons(season)).map((ss) => [ss.sid, ss]),
		);
		for (const row of rows) {
			if (row.gp === 0) {
				continue;
			}
			const line = decodeStatsRow(row);
			const totals: Record<string, number> = { gp: line.gp, ba: 0 };
			for (const key of COLLEGE_BOX_STATS) {
				totals[key] = line[key];
			}
			const per = perOf(line);
			const c = careers.getOrInsertComputed(row.pid, () => ({
				lines: [],
				value: 0,
				gp: 0,
				min: 0,
				perMin: 0,
				titles: 0,
				tourneys: 0,
			}));
			const value = per * line.min;
			c.lines.push({
				season,
				sid: row.sid,
				gp: line.gp,
				min: line.min,
				per,
				value,
				totals,
			});
			c.value += value;
			c.gp += line.gp;
			c.min += line.min;
			c.perMin += value;
			const ss = schoolSeasons.get(row.sid);
			if (ss && ss.tourneyRoundsWon >= 0) {
				c.tourneys += 1;
				if (ss.tourneyRoundsWon >= CHAMPION) {
					c.titles += 1;
				}
			}
		}
	}
	return careers;
};

// The rows the pros' page shape takes (most.ts): best season and career
// lines, his schools where a pro has teams.
const formatRows = async (
	top: { p: Player; c: Career; most: Most }[],
	type: string,
) => {
	const schools = await getSchools();
	const abbrevOf = (tid: number) => schools.get(sidOfTid(tid))?.abbrev ?? "";
	const hof = new Set(g.get("collegeHof") ?? []);
	const coarsen = g.get("hideRatingsOnesDigit");

	const lineStats = (line: SeasonLine) => ({
		...processPlayerStats(line.totals as any, BOX_STATS, "perGame"),
		per: line.per,
		season: line.season,
		tid: schoolTid(line.sid),
		abbrev: abbrevOf(schoolTid(line.sid)),
	});

	return top.map(({ p, c, most }) => {
		const override = most.extra?.bestSeasonOverride;
		const best =
			(override !== undefined
				? c.lines.find((line) => line.season === override)
				: undefined) ?? maxBy(c.lines, (line) => line.value)!;
		const career: Record<string, number> = { gp: 0, ba: 0 };
		for (const line of c.lines) {
			for (const [key, value] of Object.entries(line.totals)) {
				career[key] = (career[key] ?? 0) + value;
			}
		}
		const ratings = collegeRatings(p, c);
		const bestRatings =
			ratings.find((row) => row.season === best.season) ?? ratings.at(-1);
		const extra = most.extra;
		const shown = {
			...most,
			extra:
				extra?.tid !== undefined
					? { ...extra, abbrev: abbrevOf(extra.tid) }
					: extra,
		};
		return {
			pid: p.pid,
			firstName: p.firstName,
			lastName: p.lastName,
			jerseyNumber: p.jerseyNumber,
			awards: p.awards.filter(
				(award) => override === undefined || award.season === override,
			),
			draft: p.draft,
			// His last college season, where a pro has his retirement (none
			// while he's still in school).
			retiredYear: careerOver(p) ? c.lines.at(-1)!.season : Infinity,
			bestPos: bestRatings?.pos ?? "?",
			peakOvr: Math.max(0, ...ratings.map(fuzzOvr)),
			bestStats: lineStats(best),
			careerStats: {
				...processPlayerStats(career as any, BOX_STATS, "perGame"),
				per: c.min > 0 ? c.perMin / c.min : 0,
			},
			statsTids: [...new Set(c.lines.map((line) => schoolTid(line.sid)))],
			hof: hof.has(p.pid),
			most:
				coarsen && p.tid !== PLAYER.RETIRED
					? coarsenMostForDisplay(shown, type)
					: shown,
		};
	});
};

// (Read a few thousand players at a time: a long league's college players
// would not all fit at once.)
const CHUNK = 2000;

// Best Players From a country (frivolities/most/country/<country>/college),
// from the college side's Countries.
const countryList = (country: string): List => ({
	title: `Best Players From ${country}`,
	description: `These are the best college players from the country ${country}. <a href="${helpers.leagueUrl(
		["frivolities", "countries", "college"],
	)}">Other countries.</a>`,
	filter: (p) => helpers.getCountry(p.born.loc) === country,
	getValue: careerValue,
});

export const collegeMost = async (type: string, arg?: string) => {
	const list =
		type === "country" && arg !== undefined ? countryList(arg) : LISTS[type];
	if (!list) {
		throw new Error(`Unknown type "${type}"`);
	}
	const careers = await collegeCareers();
	const noRatings =
		list.ratings && g.get("challengeNoRatings")
			? ' Because you\'re using the "no visible ratings" challenge mode, only retired players are shown here.'
			: "";

	type Entry = { p: Player; c: Career; most: Most };
	let top: Entry[] = [];
	const pids = [...careers.keys()];
	for (let i = 0; i < pids.length; i += CHUNK) {
		const players = await idb.merged.players.getAll({
			pids: pids.slice(i, i + CHUNK),
		});
		for (const p of players) {
			const c = careers.get(p.pid)!;
			if (noRatings && p.tid !== PLAYER.RETIRED) {
				continue;
			}
			if (list.filter && !list.filter(p, c)) {
				continue;
			}
			const most = list.getValue(p, c);
			if (most === undefined) {
				continue;
			}
			for (const row of Array.isArray(most) ? most : [most]) {
				const lastValue = top.at(-1)?.most.value;
				if (
					top.length >= LIMIT &&
					lastValue !== undefined &&
					row.value <= lastValue
				) {
					continue;
				}
				top.push({ p, c, most: row });
				top.sort((a, b) => b.most.value - a.most.value);
				top = top.slice(0, LIMIT);
			}
		}
	}

	const players = await formatRows(top, type);

	const ordered = list.sortParams
		? orderBy(players, ...list.sortParams)
		: players;
	// (one_team's tiebreak rides on its value: shown whole.)
	for (const p of ordered) {
		if (typeof p.most.value === "number" && type === "one_team") {
			p.most = { ...p.most, value: Math.floor(p.most.value) };
		}
	}

	return {
		arg,
		college: true,
		description: list.description + noRatings,
		extraCols: list.extraCols ?? [],
		extraProps: undefined,
		players: addFirstNameShort(ordered.map((p, i) => ({ ...p, rank: i + 1 }))),
		stats: COLLEGE_HOF_STATS,
		title: list.title,
		type,
	};
};

// FRIVOLITIES' COUNTRIES for the college level (frivolities/countries/
// college): the pros' page (colleges.ts) on college careers - players from
// each country, those still in school, College Hall of Famers, games and
// points, and the best of them by the College Hall of Fame's measure.
export const collegeCountries = async () => {
	const careers = await collegeCareers();
	const hof = new Set(g.get("collegeHof") ?? []);

	type Info = {
		numPlayers: number;
		numActivePlayers: number;
		numHof: number;
		gp: number;
		displayStat: number;
		best: { p: Player; c: Career };
	};
	const infos = new Map<string, Info>();
	const pids = [...careers.keys()];
	for (let i = 0; i < pids.length; i += CHUNK) {
		const players = await idb.merged.players.getAll({
			pids: pids.slice(i, i + CHUNK),
		});
		for (const p of players) {
			const c = careers.get(p.pid)!;
			const name = helpers.getCountry(p.born.loc);
			const info = infos.getOrInsertComputed(name, () => ({
				numPlayers: 0,
				numActivePlayers: 0,
				numHof: 0,
				gp: 0,
				displayStat: 0,
				best: { p, c },
			}));
			info.numPlayers += 1;
			if (p.tid === PLAYER.COLLEGE) {
				info.numActivePlayers += 1;
			}
			if (hof.has(p.pid)) {
				info.numHof += 1;
			}
			info.gp += c.gp;
			for (const line of c.lines) {
				info.displayStat += line.totals.pts ?? 0;
			}
			if (c.value >= info.best.c.value) {
				info.best = { p, c };
			}
		}
	}

	const entries = [...infos.entries()];
	const rows = await formatRows(
		entries.map(([, info]) => ({
			p: info.best.p,
			c: info.best.c,
			most: { value: info.best.c.value },
		})),
		"country",
	);
	const players = addFirstNameShort(
		rows.map((row, i) => {
			// His school: where he played the most minutes, as a pro's team
			// is where he did the most.
			const minBySid = new Map<number, number>();
			for (const line of entries[i]![1].best.c.lines) {
				minBySid.set(line.sid, (minBySid.get(line.sid) ?? 0) + line.min);
			}
			const sid = maxBy([...minBySid], ([, min]) => min)![0];
			return { ...row, legacyTid: schoolTid(sid) };
		}),
	);

	return {
		college: true,
		infos: entries.map(([name, info], i) => ({
			name,
			numPlayers: info.numPlayers,
			numActivePlayers: info.numActivePlayers,
			numHof: info.numHof,
			numRetired: 0,
			gp: info.gp,
			displayStat: info.displayStat,
			valueStat: info.best.c.value,
			p: players[i]!,
		})),
		stats: COLLEGE_HOF_STATS,
		displayStat: "pts",
	};
};
