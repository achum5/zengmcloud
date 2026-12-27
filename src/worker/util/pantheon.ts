import { PHASE, PLAYER } from "../../common/constants.ts";
import { leaderAwardCategories } from "../../common/awards.ts";
import { atLevel } from "../../common/college.ts";
import {
	defaultAwards,
	defaultAwardsBasketball,
	defaultGameAttributes,
} from "../../common/defaultGameAttributes.ts";
import type { AwardSettings, Player, PlayerAward } from "../../common/types.ts";
import { orderBy } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import goatFormula from "./goatFormula.ts";
import { getPhaseShown } from "./liveGameGate.ts";

// THE LEAGUE'S PANTHEON: its best players ever on five levels, the pyramid
// that Bill Simmons draws in The Book of Basketball, with as many players on
// it as his: 96, and 12 on the top level.
//
// His case for a player starts with a résumé, the same few things for
// everybody: "17 years, 12 quality, 7 All-Stars", how often he was top 5, top
// 10 or top 15 in the league, All-Defense, what he led the league in, his
// peak, his playoff peak, the champions he was the best or second best player
// on, the 42 Club. Each of those is worth points here (PANTHEON_CATEGORIES),
// and what they are worth is set so that the real players' order in 2010
// comes out as close to his as those things alone can put it: 12 of his first
// 13 in the first 13, 22 of his first 25 in the first 25.
//
// A level takes players in that order, and only those with the points for it,
// so a young league's fills up over the years and in an old one a new player
// has to pass somebody.
//
// Everything is read from what a player's page has, his stats rows and his
// awards, and is worked out from scratch each time: nothing is stored.
//
// A season is measured against the best of that same season (seasonBests), so
// it counts the same in any era, at any season length and in any league.

export const PANTHEON_LEVELS = [
	{ name: "The Pantheon", seats: 12, points: 200 },
	{ name: "Level 4", seats: 12, points: 140 },
	{ name: "Level 3", seats: 20, points: 100 },
	{ name: "Level 2", seats: 24, points: 75 },
	{ name: "Level 1", seats: 28, points: 50 },
];

export const PANTHEON_CATEGORIES = [
	"titles",
	"mvp",
	"finalsMvp",
	"allLeague",
	"allStar",
	"defense",
	"leader",
	"quality",
	"peak",
	"playoffPeak",
	"club42",
] as const;
export type PantheonCategory = (typeof PANTHEON_CATEGORIES)[number];

// What everything is worth.
export const PANTHEON_POINTS = {
	titleBest: 15, // the best player on a champion
	titleSecond: 8, // the second best
	titleOther: 8, // anybody else, by how much he did next to the best
	mvp: 20,
	mvpTop5: 3,
	mvpTop10: 1,
	finalsMvp: 15,
	allLeague: [5, 3, 1], // top 5, top 10, top 15
	allStar: 3,
	allDefensive: 2,
	dpoy: 3,
	leader: 2,
	quality: 2, // a quality season
	peak: 10, // his best three seasons in a row, as good as the best few's
	playoffPeak: 10, // the same, for his best two playoff runs
	club42: 10,
};

// A quality season is close to half as good as the season's best few (which
// makes his 11 for Patrick Ewing 11 here, and his 12 for Scottie Pippen 11).
const QUALITY_SHARE = 0.45;
const PEAK_SEASONS = 3;
const PLAYOFF_PEAK_RUNS = 2;
// The 42 Club: that many points, rebounds and assists a game, over that many
// games of one postseason.
const CLUB_42_TOTAL = 42;
const CLUB_42_GAMES = 13;

// ------------------------------------------------------------- WHAT AN AWARD IS

export type Honor =
	| "title"
	| "allStar"
	| "mvp"
	| "finalsMvp"
	| "dpoy"
	| "allLeague"
	| "allDefensive"
	| "leader";

type AwardSetting = AwardSettings[number];

const DEFAULT_SETTINGS = [
	...Object.values(defaultAwards),
	...Object.values(defaultAwardsBasketball),
] as AwardSetting[];

// By what an award is given for, not what it is called: a league can rename
// any of them.
const honorOfSetting = (setting: AwardSetting): Honor | undefined => {
	if (setting.rookie || setting.bench || setting.mip) {
		return undefined;
	}
	const defense = setting.showStats === "defense";
	if (setting.numTeams !== undefined) {
		return defense ? "allDefensive" : "allLeague";
	}
	if (setting.statRange !== undefined) {
		return setting.statRange === -1 || setting.statRange === "playoffs"
			? "finalsMvp"
			: undefined;
	}
	if (setting.actAs === "mvp") {
		return "mvp";
	}
	// (Any other award for one player is the league's own, and could be for
	// anything: the worst player with minutes...)
	return defense ? "dpoy" : undefined;
};

type FoundHonor = { honor: Honor; rank: number; stat?: string };

// The awards that go by a name alone, and the rest as they were written down
// before they could be renamed.
const honorOfName = new Map<string, FoundHonor>([
	...leaderAwardCategories.map(
		({ name, stat }) =>
			[name, { honor: "leader", rank: 1, stat }] as [string, FoundHonor],
	),
	["Won Championship", { honor: "title", rank: 1 }],
	["All-Star", { honor: "allStar", rank: 1 }],
]);
for (const { shortName, name, teamNum } of Object.values(
	goatFormula.OLD_AWARD_VARIABLES,
) as { shortName: string; name: string; teamNum?: number }[]) {
	const setting = DEFAULT_SETTINGS.find((row) => row.shortName === shortName);
	const honor = setting ? honorOfSetting(setting) : undefined;
	if (honor) {
		honorOfName.set(name, { honor, rank: teamNum ?? 1 });
	}
}

export const honorOf = (
	award: PlayerAward,
	settings: readonly AwardSetting[],
): FoundHonor | undefined => {
	if (award.type !== undefined) {
		return honorOfName.get(award.type);
	}
	const same = (setting: AwardSetting) =>
		setting.shortName === award.shortName &&
		(setting.numTeams === undefined) === (award.numTeams === undefined);
	const setting = settings.find(same) ?? DEFAULT_SETTINGS.find(same);
	const honor = setting && honorOfSetting(setting);
	if (!honor) {
		return undefined;
	}
	const rank = award.rank ?? 1;
	if ((honor === "finalsMvp" || honor === "dpoy") && rank > 1) {
		return undefined;
	}
	return { honor, rank };
};

// ------------------------------------------------------------------ A CAREER

type Line = {
	season: number;
	tid: number;
	value: number;
	gp: number;
	pts: number;
	trb: number;
	ast: number;
};

export type PantheonCareer = {
	pid: number;
	firstName: string;
	lastName: string;
	retiredYear: number; // Infinity: he hasn't
	regular: Line[]; // one a season, the oldest first
	playoffs: Line[];
	honors: (FoundHonor & { season: number })[];
};

type StatsRow = Player["stats"][number];

// What a season was worth: the Hall of Fame's measure (madeHof).
const rowValue = (row: StatsRow) =>
	((row.ows ?? 0) + (row.dws ?? 0) + (row.ewa ?? 0)) / 2;

export const pantheonCareer = (
	pRaw: Pick<
		Player,
		"pid" | "firstName" | "lastName" | "retiredYear" | "stats" | "awards"
	>,
	settings: readonly AwardSetting[],
): PantheonCareer | undefined => {
	const p = atLevel(pRaw, "pro");
	const regular = new Map<number, Line>();
	const playoffs = new Map<number, Line>();
	for (const row of p.stats) {
		if (!row.gp && !row.min) {
			continue;
		}
		const lines = row.playoffs ? playoffs : regular;
		let line = lines.get(row.season);
		if (!line) {
			line = {
				season: row.season,
				tid: row.tid,
				value: 0,
				gp: 0,
				pts: 0,
				trb: 0,
				ast: 0,
			};
			lines.set(row.season, line);
		}
		line.tid = row.tid;
		line.value += rowValue(row);
		line.gp += row.gp ?? 0;
		line.pts += row.pts ?? 0;
		// (The first real seasons on file have only a total.)
		line.trb += (row as any).trb ?? (row.orb ?? 0) + (row.drb ?? 0);
		line.ast += row.ast ?? 0;
	}
	if (regular.size === 0 && playoffs.size === 0) {
		return undefined;
	}

	const honors: PantheonCareer["honors"] = [];
	for (const award of p.awards) {
		const honor = honorOf(award, settings);
		if (honor) {
			honors.push({ season: award.season, ...honor });
		}
	}

	return {
		pid: p.pid,
		firstName: p.firstName,
		lastName: p.lastName,
		retiredYear: p.retiredYear,
		regular: orderBy([...regular.values()], "season"),
		playoffs: orderBy([...playoffs.values()], "season"),
		honors,
	};
};

// ------------------------------------------------------------- A SEASON'S BEST

// Players a team, at least, for a season's best to be on file. A league
// started with today's real players has their past seasons, but not those of
// the men they played with.
const ON_FILE = 3;

export type SeasonState = {
	// The season going on, and what of it is over.
	season: number;
	regularSeasonOver: boolean;
	playoffsOver: boolean;
	numGames: (season: number) => number;
	// The fewest games a champion played that postseason, and how long a game
	// is next to a normal one.
	numGamesToTitle: (season: number) => number;
	gameLength: number;
};

const averageOfBest = (values: number[], n: number) => {
	const best = values.sort((a, b) => b - a).slice(0, n);
	return best.length === 0
		? 0
		: best.reduce((sum, value) => sum + value, 0) / best.length;
};

const lineTeam = (line: Line) => `${line.season}:${line.tid}`;

// What the best were worth in each season: the regular season's best few, as
// many as there were teams, and the playoffs' best, one for every six teams.
// (A season without them all on file goes by no less than the nearest one
// that has them, for as many games, and one still being played by no less
// than the last one, or everybody's year would be a great one on opening
// night.) And who did the most in the playoffs for each team.
export const seasonBests = (
	careers: readonly PantheonCareer[],
	state: SeasonState,
) => {
	const seasons = new Map<
		number,
		{
			tids: Set<number>;
			regular: { values: number[]; gp: number };
			playoffs: { values: number[]; gp: number };
		}
	>();
	const teams = new Map<string, number[]>();
	for (const career of careers) {
		for (const type of ["regular", "playoffs"] as const) {
			for (const line of career[type]) {
				let row = seasons.get(line.season);
				if (!row) {
					row = {
						tids: new Set(),
						regular: { values: [], gp: 0 },
						playoffs: { values: [], gp: 0 },
					};
					seasons.set(line.season, row);
				}
				row.tids.add(line.tid);
				row[type].values.push(line.value);
				row[type].gp = Math.max(row[type].gp, line.gp);
			}
		}
		for (const line of career.playoffs) {
			const key = lineTeam(line);
			const values = teams.get(key);
			if (values) {
				values.push(line.value);
			} else {
				teams.set(key, [line.value]);
			}
		}
	}

	for (const values of teams.values()) {
		values.sort((a, b) => b - a);
	}

	const own = [...seasons].map(([season, { tids, regular, playoffs }]) => {
		const over = season < state.season;
		return {
			season,
			onFile: regular.values.length >= ON_FILE * tids.size,
			regular: {
				over: over || state.regularSeasonOver,
				gp: regular.gp,
				best: averageOfBest(regular.values, Math.max(5, tids.size)),
			},
			playoffs: {
				over: over || state.playoffsOver,
				gp: playoffs.gp,
				best: averageOfBest(
					playoffs.values,
					Math.max(2, Math.floor(tids.size / 6)),
				),
			},
		};
	});

	const norms = new Map<number, { regular: number; playoffs: number }>();
	for (const row of own) {
		const norm = (type: "regular" | "playoffs") => {
			const { best, gp, over } = row[type];
			if (row.onFile && over) {
				return best;
			}
			let nearest: (typeof own)[number] | undefined;
			for (const other of own) {
				if (
					other !== row &&
					other.onFile &&
					other[type].over &&
					other[type].best > 0 &&
					(!nearest ||
						Math.abs(other.season - row.season) <
							Math.abs(nearest.season - row.season))
				) {
					nearest = other;
				}
			}
			if (!nearest) {
				return best;
			}
			const scale = over
				? gp / Math.max(1, nearest[type].gp)
				: type === "regular"
					? state.numGames(row.season) / state.numGames(nearest.season)
					: 1;
			return Math.max(best, nearest[type].best * scale);
		};
		norms.set(row.season, {
			regular: norm("regular"),
			playoffs: norm("playoffs"),
		});
	}

	return { norms, teams, state };
};

// ----------------------------------------------------------------- THE RANKING

export type PantheonRow = {
	career: PantheonCareer;
	rank: number;
	total: number;
	points: Record<PantheonCategory, number>;
	// Each season against its best (1: as good as they were on average).
	seasons: { season: number; share: number; quality: boolean }[];
	peak: number[]; // the seasons of it
	playoffPeak: number[];
	club42: number[];
	// place: 1 for the best player on the team in those playoffs, 2 for the
	// second best.
	titles: { season: number; place: number }[];
};

export const pantheonLastName = ({ career }: PantheonRow) =>
	career.lastName || career.firstName;

const sum = (values: number[]) => values.reduce((a, b) => a + b, 0);

// The three seasons in a row (that he played in) with the most in them.
const bestInARow = <T extends { share: number }>(rows: T[], n: number) => {
	let best = rows.slice(0, n);
	for (let i = 1; i + n <= rows.length; i++) {
		const other = rows.slice(i, i + n);
		if (
			sum(other.map((row) => row.share)) > sum(best.map((row) => row.share))
		) {
			best = other;
		}
	}
	return best;
};

// Everybody, the best first, by what he had done through the season.
export const rankPantheon = (
	careers: readonly PantheonCareer[],
	{ norms, teams, state }: ReturnType<typeof seasonBests>,
	through = Infinity,
): PantheonRow[] => {
	const share = (line: Line, type: "regular" | "playoffs") => {
		const norm = norms.get(line.season)?.[type] ?? 0;
		return norm > 0 ? Math.max(0, line.value / norm) : 0;
	};

	const rows: PantheonRow[] = [];
	for (const career of careers) {
		const seasons = career.regular
			.filter((line) => line.season <= through)
			.map((line) => {
				const his = share(line, "regular");
				return {
					season: line.season,
					share: his,
					quality: his >= QUALITY_SHARE,
				};
			});
		const playoffs = career.playoffs.filter((line) => line.season <= through);
		if (seasons.length === 0 && playoffs.length === 0) {
			continue;
		}

		const peak = bestInARow(seasons, PEAK_SEASONS);
		const playoffPeak = orderBy(
			playoffs.map((line) => ({
				season: line.season,
				share: share(line, "playoffs"),
			})),
			"share",
			"desc",
		)
			.slice(0, PLAYOFF_PEAK_RUNS)
			.filter((row) => row.share > 0);
		const club42 = playoffs
			.filter(
				(line) =>
					line.gp >=
						Math.min(CLUB_42_GAMES, state.numGamesToTitle(line.season)) &&
					(line.pts + line.trb + line.ast) / line.gp >=
						CLUB_42_TOTAL * state.gameLength,
			)
			.map((line) => line.season);

		const points: PantheonRow["points"] = {
			titles: 0,
			mvp: 0,
			finalsMvp: 0,
			allLeague: 0,
			allStar: 0,
			defense: 0,
			leader: 0,
			quality:
				PANTHEON_POINTS.quality * seasons.filter((row) => row.quality).length,
			peak:
				(PANTHEON_POINTS.peak * sum(peak.map((row) => row.share))) /
				PEAK_SEASONS,
			playoffPeak:
				(PANTHEON_POINTS.playoffPeak *
					sum(playoffPeak.map((row) => row.share))) /
				PLAYOFF_PEAK_RUNS,
			club42: PANTHEON_POINTS.club42 * club42.length,
		};

		const titles: PantheonRow["titles"] = [];
		for (const { season, honor, rank } of career.honors) {
			if (season > through) {
				continue;
			}
			if (honor === "title") {
				const line = playoffs.find((row) => row.season === season);
				const team = line ? teams.get(lineTeam(line))! : [];
				const place = line ? 1 + team.indexOf(line.value) : Infinity;
				titles.push({ season, place });
				if (place === 1) {
					points.titles += PANTHEON_POINTS.titleBest;
				} else if (place === 2) {
					points.titles += PANTHEON_POINTS.titleSecond;
				} else if (line && team[0]! > 0) {
					points.titles +=
						(PANTHEON_POINTS.titleOther * Math.max(0, line.value)) / team[0]!;
				}
			} else if (honor === "mvp") {
				points.mvp +=
					rank === 1
						? PANTHEON_POINTS.mvp
						: rank <= 5
							? PANTHEON_POINTS.mvpTop5
							: PANTHEON_POINTS.mvpTop10;
			} else if (honor === "finalsMvp") {
				points.finalsMvp += PANTHEON_POINTS.finalsMvp;
			} else if (honor === "allLeague") {
				points.allLeague +=
					PANTHEON_POINTS.allLeague[rank - 1] ??
					PANTHEON_POINTS.allLeague.at(-1)!;
			} else if (honor === "allDefensive") {
				points.defense += PANTHEON_POINTS.allDefensive;
			} else if (honor === "dpoy") {
				points.defense += PANTHEON_POINTS.dpoy;
			} else if (honor === "leader") {
				points.leader += PANTHEON_POINTS.leader;
			} else {
				points.allStar += PANTHEON_POINTS.allStar;
			}
		}

		rows.push({
			career,
			rank: 0,
			total: sum(Object.values(points)),
			points,
			seasons,
			peak: peak.map((row) => row.season),
			playoffPeak: playoffPeak.map((row) => row.season).sort((a, b) => a - b),
			club42,
			titles: orderBy(titles, "season"),
		});
	}

	rows.sort((a, b) => b.total - a.total || a.career.pid - b.career.pid);
	for (const [i, row] of rows.entries()) {
		row.rank = i + 1;
	}
	return rows;
};

// Who sits where: in order, each on the highest level that has a seat left
// and takes his points.
export const seatPantheon = (rows: readonly PantheonRow[]) => {
	let i = 0;
	return PANTHEON_LEVELS.map((level) => {
		const seated: PantheonRow[] = [];
		while (
			seated.length < level.seats &&
			rows[i] !== undefined &&
			rows[i]!.total >= level.points
		) {
			seated.push(rows[i]!);
			i += 1;
		}
		return { ...level, rows: seated };
	});
};

// The first season anybody had a seat at the end of. (A career is never worth
// less than it was, so only those who have the points now could have.)
export const firstPantheonSeason = (
	careers: readonly PantheonCareer[],
	bests: ReturnType<typeof seasonBests>,
) => {
	const least = PANTHEON_LEVELS.at(-1)!.points;
	const enough = rankPantheon(careers, bests)
		.filter((row) => row.total >= least)
		.map((row) => row.career);
	return [...bests.norms.keys()]
		.sort((a, b) => a - b)
		.find(
			(season) => (rankPantheon(enough, bests, season)[0]?.total ?? 0) >= least,
		);
};

// ------------------------------------------------------------------ THE LEAGUE

// The retired players' careers don't change while the league is played, and
// after 100 years there are far more of them than anybody else: read once,
// until somebody else retires or the page is opened again.
let retiredCache: { key: string; careers: PantheonCareer[] } | undefined;

const retiredCareers = async (settings: AwardSettings, reread: boolean) => {
	const inDb = await idb.league.countFromIndex(
		"players",
		"tid",
		PLAYER.RETIRED,
	);
	const inCache = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.RETIRED)
	).length;
	const key = `${g.get("lid")}:${inDb}:${inCache}`;
	if (reread || retiredCache?.key !== key) {
		const careers: PantheonCareer[] = [];
		await idb.merged.players.forEach({ activeAndRetired: true }, (p) => {
			if (p.tid === PLAYER.RETIRED) {
				const career = pantheonCareer(p, settings);
				if (career) {
					careers.push(career);
				}
			}
		});
		retiredCache = { key, careers };
	}
	return retiredCache.careers;
};

export const loadPantheon = async (reread: boolean) => {
	const season = g.get("season");
	const settings = g.get("awards");
	// (While the game that ended the season is still being played live, nothing
	// that came of it shows - see liveGameGate.ts.)
	const phase = await getPhaseShown();
	const held = phase <= PHASE.PLAYOFFS && g.get("phase") > PHASE.PLAYOFFS;

	const active: PantheonCareer[] = [];
	for (const p of await idb.cache.players.indexGetAll("playersByTid", [
		PLAYER.FREE_AGENT,
		Infinity,
	])) {
		const career = pantheonCareer(p, settings);
		if (career) {
			active.push(career);
		}
	}

	let careers = [...(await retiredCareers(settings, reread)), ...active];
	if (held) {
		careers = careers.map((career) => ({
			...career,
			retiredYear:
				career.retiredYear === season ? Infinity : career.retiredYear,
			honors: career.honors.filter(
				(row) => row.season !== season || row.honor === "allStar",
			),
		}));
	}

	return {
		careers,
		bests: seasonBests(careers, {
			season,
			regularSeasonOver: phase >= PHASE.PLAYOFFS,
			playoffsOver: phase > PHASE.PLAYOFFS,
			numGames: (year) => g.get("numGames", year),
			numGamesToTitle: (year) =>
				g
					.get("numGamesPlayoffSeries", year)
					.reduce((games, length) => games + Math.ceil(length / 2), 0),
			gameLength:
				(g.get("quarterLength") * g.get("numPeriods")) /
				(defaultGameAttributes.quarterLength *
					defaultGameAttributes.numPeriods),
		}),
	};
};
