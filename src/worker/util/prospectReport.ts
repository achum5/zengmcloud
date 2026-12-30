import {
	collegeClassLabel,
	isCollegeGid,
	isSchoolTid,
	sidOfTid,
} from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type CollegeGame,
} from "../../common/collegeTypes.ts";
import type { ScoutPlay } from "../../common/scoutTape.ts";
import {
	readProspect,
	SCOUT_TRAITS,
	type ScoutRead,
	type ScoutTrait,
} from "../../common/scoutTraits.ts";
import { PLAYER } from "../../common/constants.ts";
import type { Player } from "../../common/types.ts";
import { last } from "../../common/utils.ts";
import { boardSeason } from "../core/collegeLevel/declare.ts";
import { lastPickNow } from "../core/collegeLevel/draftClass.ts";
import {
	isScoutable,
	draftRanking,
	scoutLineOf,
	scoutRatedOf,
	scoutedRatingsOf,
	scoutViewOf,
	shownRatingsOf,
	trackedCount,
	type ScoutLine,
	type ScoutView,
} from "../core/collegeLevel/scouting.ts";
import { projectCollegeProspects } from "../core/collegeLevel/draftClass.ts";
import { gameRank } from "../core/collegeLevel/ranks.ts";
import { getSchoolGames } from "../core/collegeLevel/read.ts";
import { collegeLinesOf } from "../core/collegeLevel/stats.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { careerOutlook } from "../core/player/careerOutlook.ts";
import {
	shownInjuries,
	type ShownInjury,
} from "../core/player/shownInjuries.ts";
import addFirstNameShort from "./addFirstNameShort.ts";
import { getLiveGate } from "./liveGameGate.ts";
import { getLiveShown } from "./liveGameShown.ts";
import { coarseRules } from "./proCollege.ts";

// A PROSPECT'S SCOUTING REPORT, laid out the way draft outlets' are (ESPN's
// and DraftExpress's strengths and weaknesses videos, The Ringer's and No
// Ceilings' guides, CBS's and SI's boards - what they have in common): where
// he's projected, his strengths and then his weaknesses, each a part of his
// game with the number behind it, his place among prospects his size and the
// plays that show it; how likely he is to become an All-Star, a starter or
// neither (ESPN's draft projections); his seasons, his last games and his
// games against ranked teams; how he scores, by zone; and the pros he plays
// like. Numbers and plays only: nothing written.

export type ReportPlay = {
	gid: number;
	// Its line in the game's tape (RecapReelRow.scout).
	i: number;
	word: string;
	period: number;
	clock: number;
	opp: { tid: number; abbrev: string; region: string; rank?: number };
	// (Or on a neutral floor.)
	home: boolean;
	date?: string;
	day: number;
};

export type ReportTrait = ScoutRead & {
	label: string;
	ratings: { key: string; value: number }[];
	stat?: string;
	plays: ReportPlay[];
};

export type ReportZone = {
	label: string;
	made: number;
	att: number;
	// Share of his shots from the floor (none for free throws).
	share?: number;
	// What the other prospects shoot from there.
	others?: number;
};

// A pro he plays like, as he is now.
export type ReportComp = {
	pid: number;
	firstName: string;
	firstNameShort: string;
	lastName: string;
	skills: string[];
	injury: Player["injury"];
	tid: number;
	abbrev: string;
	age: number;
	ovr: number;
	stats?: { pts: number; trb: number; ast: number };
	draft?: { year: number; round: number; pick: number };
};

// A line of his college numbers, per game.
export type ReportStats = {
	gp: number;
	min: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fgp?: number;
	tpp?: number;
	ftp?: number;
	tsp?: number;
	per?: number;
};

export type ReportSeason = {
	season: number;
	tid: number;
	abbrev: string;
	classLabel?: string;
	ovr?: number;
	pot?: number;
	stats: ReportStats;
};

// How likely he is to be this good, his first pro season and at his best.
export type ReportLevel = {
	label: string;
	desc: string;
	rookie: number;
	best: number;
};

export type ProspectReport = {
	pid: number;
	season: number;
	classLabel?: string;
	proj?: { pick: number; lastPick: number };
	recruit?: { stars?: number; rank?: number };
	injuries: ShownInjury[];
	strengths: ReportTrait[];
	weaknesses: ReportTrait[];
	others: ReportTrait[];
	outlook: ReportLevel[];
	comps: ReportComp[];
	seasons: ReportSeason[];
	// Out of the latest of them: his last games, and those against ranked
	// teams.
	recent?: ReportStats;
	ranked?: ReportStats;
	// Where he ranks in it among this many of the draft's prospects.
	ranks?: { of: number; stats: Partial<Record<keyof ReportStats, number>> };
	zones: ReportZone[];
	statsSeason?: number;
};

const one = (x: number) => x.toFixed(1);
const pct = (made: number, att: number) => `${one((100 * made) / att)}%`;

// The number behind each part of his game, from his college season.
const STAT_OF: Record<ScoutTrait, (x: ScoutLine) => string | undefined> = {
	three: (x) =>
		x.tpa! > 0
			? `${pct(x.tp!, x.tpa!)} on ${one(x.tpa! / x.gp)} threes a game`
			: "No threes tried",
	mid: (x) =>
		x.fgaMidRange! > 0
			? `${pct(x.fgMidRange!, x.fgaMidRange!)} on ${one(x.fgaMidRange! / x.gp)} mid-range shots a game`
			: undefined,
	rim: (x) =>
		x.fgaAtRim! > 0
			? `${pct(x.fgAtRim!, x.fgaAtRim!)} on ${one(x.fgaAtRim! / x.gp)} shots at the rim a game`
			: undefined,
	post: (x) =>
		x.fgaLowPost! > 0
			? `${pct(x.fgLowPost!, x.fgaLowPost!)} on ${one(x.fgaLowPost! / x.gp)} post shots a game`
			: undefined,
	handle: (x) => {
		const used = x.fga! + 0.44 * x.fta! + x.tov!;
		return used > 0
			? `${one(x.tov! / x.gp)} turnovers a game, ${pct(x.tov!, used)} of his plays`
			: undefined;
	},
	passing: (x) =>
		`${one(x.ast! / x.gp)} assists a game${
			x.tov! > 0 ? `, ${one(x.ast! / x.tov!)} per turnover` : ""
		}`,
	rebounding: (x) =>
		`${one((x.orb! + x.drb!) / x.gp)} rebounds a game, ${one(x.orb! / x.gp)} offensive`,
	rimProtection: (x) => `${one(x.blk! / x.gp)} blocks a game`,
	perimeter: (x) => `${one(x.stl! / x.gp)} steals a game`,
	athleticism: () => undefined,
};

const ZONES: { label: string; made: string; att: string }[] = [
	{ label: "At the rim", made: "fgAtRim", att: "fgaAtRim" },
	{ label: "Post", made: "fgLowPost", att: "fgaLowPost" },
	{ label: "Mid-range", made: "fgMidRange", att: "fgaMidRange" },
	{ label: "Threes", made: "tp", att: "tpa" },
	{ label: "Free throws", made: "ft", att: "fta" },
];

const zonesOf = (
	line: ScoutLine | undefined,
	others: readonly ScoutLine[],
): ReportZone[] =>
	line && line.fga! > 0
		? ZONES.map(({ label, made, att }) => {
				const sum = (key: string) =>
					others.reduce((total, x) => total + (x[key] ?? 0), 0);
				const a = line[att] ?? 0;
				return {
					label,
					made: line[made] ?? 0,
					att: a,
					...(att === "fta" ? {} : { share: a / line.fga! }),
					...(sum(att) > 0 ? { others: sum(made) / sum(att) } : {}),
				};
			})
		: [];

// HIS COLLEGE NUMBERS.
type Sums = Record<string, number | undefined>;
const statsOf = (x: Sums, gp: number): ReportStats => {
	const sum = (key: string) => x[key] ?? 0;
	const rate = (made: number, att: number) =>
		att > 0 ? { value: (100 * made) / att } : undefined;
	return {
		gp,
		min: sum("min") / gp,
		pts: sum("pts") / gp,
		trb: (sum("orb") + sum("drb")) / gp,
		ast: sum("ast") / gp,
		stl: sum("stl") / gp,
		blk: sum("blk") / gp,
		tov: sum("tov") / gp,
		fgp: rate(sum("fg"), sum("fga"))?.value,
		tpp: rate(sum("tp"), sum("tpa"))?.value,
		ftp: rate(sum("ft"), sum("fta"))?.value,
		tsp: rate(sum("pts"), 2 * (sum("fga") + 0.44 * sum("fta")))?.value,
		per: x.per,
	};
};

const seasonsOf = (p: Player, view: ScoutView): ReportSeason[] => {
	const schools = g.get("schoolInfoCache");
	const year0 = p.school?.year0 ?? p.collegeRecruitYear0;
	return collegeLinesOf(p)
		.filter((line) => line.gp > 0)
		.map((line) => {
			const row = p.ratings.findLast((row) => row.season === line.season);
			const rating =
				row && !view.noRatings
					? shownRatingsOf(p, view.coarse, row)
					: undefined;
			const classLabel =
				year0 === undefined
					? ""
					: collegeClassLabel({ collegeYear0: year0 }, line.season);
			return {
				season: line.season,
				tid: line.tid,
				abbrev: schools[sidOfTid(line.tid)]?.abbrev ?? "",
				...(classLabel ? { classLabel } : {}),
				...(rating ? { ovr: rating("ovr"), pot: rating("pot") } : {}),
				stats: statsOf(line as unknown as Sums, line.gp),
			};
		});
};

// His last games, and his games against ranked teams, out of his school's box
// scores - if they're all there (League Settings can keep fewer).
const NUM_RECENT = 5;
const splitsOf = async (pid: number, now: ReportSeason) => {
	const hidden = (await getLiveGate()).hidden;
	const boxes: { row: Sums; ranked: boolean }[] = [];
	for (const game of await getSchoolGames(sidOfTid(now.tid), now.season)) {
		if (hidden.has(game.gid)) {
			continue;
		}
		const i = game.teams[0].tid === now.tid ? 0 : 1;
		const row: any = game.teams[i].players?.find((x: any) => x.pid === pid);
		if (row && row.min > 0) {
			boxes.push({ row, ranked: gameRank(game, 1 - i) !== undefined });
		}
	}
	if (boxes.length !== now.stats.gp) {
		return {};
	}
	const total = (some: typeof boxes) => {
		const sums: Record<string, number> = {};
		for (const { row } of some) {
			for (const key of COLLEGE_BOX_STATS) {
				sums[key] = (sums[key] ?? 0) + (row[key] ?? 0);
			}
		}
		return statsOf(sums, some.length);
	};
	const ranked = boxes.filter((x) => x.ranked);
	return {
		...(boxes.length > NUM_RECENT
			? { recent: total(boxes.slice(-NUM_RECENT)) }
			: {}),
		...(ranked.length > 0 ? { ranked: total(ranked) } : {}),
	};
};

// (Enough shots for his percentage to be held up against anybody's.)
const RANK_MIN_ATT = 25;
const RANKED: { key: keyof ReportStats; att?: string }[] = [
	{ key: "pts" },
	{ key: "trb" },
	{ key: "ast" },
	{ key: "stl" },
	{ key: "blk" },
	{ key: "fgp", att: "fga" },
	{ key: "tpp", att: "tpa" },
	{ key: "ftp", att: "fta" },
	{ key: "tsp", att: "fga" },
];
const ranksOf = (
	line: ScoutLine | undefined,
	others: readonly ScoutLine[],
): ProspectReport["ranks"] => {
	if (!line || others.length === 0) {
		return undefined;
	}
	const his = statsOf(line, line.gp);
	const theirs = others.map((x) => ({ x, stats: statsOf(x, x.gp) }));
	const stats: Partial<Record<keyof ReportStats, number>> = {};
	for (const { key, att } of RANKED) {
		const enough = (x: ScoutLine) => !att || (x[att] ?? 0) >= RANK_MIN_ATT;
		const value = his[key];
		if (value !== undefined && enough(line)) {
			stats[key] =
				1 +
				theirs.filter(({ x, stats }) => enough(x) && stats[key]! > value)
					.length;
		}
	}
	return { of: others.length + 1, stats };
};

// HOW GOOD HE MAY GET, in the levels ESPN's draft projections go by: the
// game's own progs run on from what the scouts see (player/careerOutlook.ts),
// each ending held up against the pros of today.
const LEVELS: {
	label: string;
	desc: string;
	// The best this many a team in the league.
	perTeam: number;
}[] = [
	{ label: "Superstar", desc: "one of the top", perTeam: 1 / 6 },
	{ label: "All-Star", desc: "one of the top", perTeam: 0.8 },
	{ label: "Starter", desc: "one of the top", perTeam: 5 },
	{ label: "Bench", desc: "one of the top", perTeam: 10 },
	{ label: "Fringe", desc: "not one of the top", perTeam: Infinity },
];
const outlookOf = async (
	p: Player,
	view: ScoutView,
	draftYear: number,
	pros: readonly Player[],
): Promise<ReportLevel[]> => {
	const row = last(p.ratings);
	if (view.noRatings || row.locked) {
		return [];
	}
	const ovrs = pros.map((pro) => last(pro.ratings).ovr).sort((a, b) => b - a);
	const teams = g.get("numActiveTeams");
	const counts = LEVELS.map(({ perTeam }) =>
		Math.max(1, Math.round(perTeam * teams)),
	);
	if (ovrs.length < counts.at(-2)!) {
		return [];
	}
	const { rookie, best } = await careerOutlook({
		ratings: scoutedRatingsOf(p, view) as any,
		age: row.season - p.born.year,
		rookieAge: draftYear + 1 - p.born.year,
		srID: p.srID,
		dailyYear: p.dailyProgs?.season === row.season ? p.dailyProgs : undefined,
		seed: p.pid,
	});
	const levelOf = (ovr: number) =>
		counts.findIndex((n) => n === Infinity || ovr >= ovrs[n - 1]!);
	const share = (all: readonly number[], i: number) =>
		all.filter((ovr) => levelOf(ovr) === i).length / all.length;
	return LEVELS.map(({ label, desc }, i) => ({
		label,
		desc: `${desc} ${counts[Math.min(i, counts.length - 2)]} players in the league`,
		rookie: share(rookie, i),
		best: share(best, i),
	}));
};

// THE PROS HE PLAYS LIKE: his size, their ratings high and low in the same
// places, about as good as he could be.
const NUM_COMPS = 3;
const COMP_RATINGS = [
	"stre",
	"spd",
	"jmp",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
];
const COMP_HGT_W = 6;
const COMP_OVR_W = 2;
const compsOf = (
	p: Player,
	view: ScoutView,
	pros: readonly Player[],
	rules: ReturnType<typeof coarseRules>,
): ReportComp[] => {
	const shapeOf = (x: Player, view: ScoutView) => {
		const row = scoutedRatingsOf(x, view) as unknown as Record<string, number>;
		const values = COMP_RATINGS.map((key) => row[key]!);
		const mean = values.reduce((sum, v) => sum + v, 0) / values.length;
		return {
			hgt: row.hgt!,
			ovr: row.ovr!,
			pot: row.pot!,
			shape: values.map((v) => v - mean),
		};
	};
	const his = shapeOf(p, view);
	const season = g.get("season");
	const nearest = pros
		.map((pro) => {
			const x = shapeOf(pro, scoutViewOf(pro, rules));
			let d =
				COMP_HGT_W * (x.hgt - his.hgt) ** 2 +
				COMP_OVR_W * (x.ovr - his.pot) ** 2;
			for (const [i, v] of x.shape.entries()) {
				d += (v - his.shape[i]!) ** 2;
			}
			return { pro, d };
		})
		.sort((a, b) => a.d - b.d || a.pro.pid - b.pro.pid)
		.slice(0, NUM_COMPS);
	return addFirstNameShort(
		nearest.map(({ pro }) => {
			const line = proLineOf(pro);
			return {
				pid: pro.pid,
				firstName: pro.firstName,
				lastName: pro.lastName,
				skills: last(pro.ratings).skills,
				injury: pro.injury,
				tid: pro.tid,
				abbrev: g.get("teamInfoCache")[pro.tid]?.abbrev ?? "",
				age: season - pro.born.year,
				ovr: shownRatingsOf(pro, scoutViewOf(pro, rules).coarse)("ovr"),
				...(line ? { stats: line } : {}),
				...(pro.draft.round > 0
					? {
							draft: {
								year: pro.draft.year,
								round: pro.draft.round,
								pick: pro.draft.pick,
							},
						}
					: {}),
			};
		}),
	);
};

// A pro's latest regular season, per game.
const proLineOf = (p: Player): ReportComp["stats"] => {
	const rows = p.stats.filter(
		(row: any) => !row.playoffs && !isSchoolTid(row.tid) && row.gp > 0,
	) as any[];
	const now = rows.filter((row) => row.season === rows.at(-1)!.season);
	const sum = (...keys: string[]) =>
		now.reduce(
			(total, row) => total + keys.reduce((x, key) => x + (row[key] ?? 0), 0),
			0,
		);
	const gp = sum("gp");
	return gp > 0
		? {
				pts: sum("pts") / gp,
				trb: sum("orb", "drb") / gp,
				ast: sum("ast") / gp,
			}
		: undefined;
};

// His plays kept (scouting.ts), the best of each trait first.
const playsOf = async (pid: number) => {
	const hidden = (await getLiveGate()).hidden;
	const kept = (await idb.cache.recapReels.getAll()).flatMap((row) =>
		row.scout && isCollegeGid(row.gid) && !hidden.has(row.gid)
			? row.scout.plays.flatMap((play) =>
					play.pid === pid ? [{ row, play }] : [],
				)
			: [],
	);
	const games = new Map(
		(kept.length > 0
			? await idb.merged.games.getAll({
					gids: [...new Set(kept.map(({ row }) => row.gid))],
				})
			: []
		).map((game) => [game.gid, game as CollegeGame]),
	);
	const schools = g.get("schoolInfoCache");
	kept.sort((a, b) => b.play.w - a.play.w || a.row.gid - b.row.gid);
	return kept.flatMap(
		({ row, play }): { play: ScoutPlay; shown: ReportPlay }[] => {
			const game = games.get(row.gid);
			const opp = game?.teams[play.t === 0 ? 1 : 0];
			const info = opp ? schools[sidOfTid(opp.tid)] : undefined;
			// (It plays on the game's box score.)
			if (!game || !opp || !info || opp.players.length === 0) {
				return [];
			}
			return [
				{
					play,
					shown: {
						gid: row.gid,
						i: play.i,
						word: play.word,
						period: play.period,
						clock: play.clock,
						opp: {
							tid: opp.tid,
							abbrev: info.abbrev,
							region: info.region,
							...(typeof (opp as any).rank === "number"
								? { rank: (opp as any).rank }
								: {}),
						},
						home: play.t === 0 || !!game.neutralSite,
						...(game.date === undefined ? {} : { date: game.date }),
						day: row.day,
					},
				},
			];
		},
	);
};

export const prospectReport = async (
	pid: number,
): Promise<ProspectReport | undefined> => {
	const stored = await idb.cache.players.get(pid);
	if (!stored || !isScoutable(stored)) {
		return undefined;
	}
	const projected = await projectCollegeProspects();
	const listedYear = [...projected.classes].find(([, men]) =>
		men.some((x) => x.pid === pid),
	)?.[0];
	// In a draft class: from overseas, or out of college for it.
	const inClass =
		stored.tid === PLAYER.UNDRAFTED &&
		(!stored.school || stored.school.exit !== undefined);
	const listed =
		inClass || projected.shown.has(pid) || listedYear !== undefined;
	// Held up against his own draft's men: the coming one's, or his class's
	// once it's in and the board is next season's.
	const boardYear = boardSeason();
	const classIn = inClass && stored.draft.year < boardYear;
	const ranking = await draftRanking(classIn ? stored.draft.year : boardYear);
	const board = ranking.slice(0, trackedCount());
	if (!listed && !board.some((x) => x.pid === pid)) {
		return undefined;
	}
	const rules = coarseRules();
	const view = scoutViewOf(stored, rules);
	// (A game still being played live isn't in his numbers yet.)
	const liveShown = await getLiveShown();
	const asShown = (p: Player) =>
		(liveShown ? liveShown.player(p) : p) as Player;
	const p = asShown(stored);
	const men = board.map((x) => (x.pid === pid ? p : asShown(x)));
	const { strengths, weaknesses, others } = readProspect(
		scoutRatedOf(p, view),
		men.map((x) => scoutRatedOf(x, view)),
	);
	const line = scoutLineOf(p);
	const plays = await playsOf(pid);
	const rating = shownRatingsOf(p, view.coarse);
	const traitsOf = (reads: ScoutRead[], good?: boolean): ReportTrait[] =>
		reads.map((read) => {
			const { label, ratings } = SCOUT_TRAITS[read.trait];
			const stat = line ? STAT_OF[read.trait](line) : undefined;
			return {
				...read,
				label,
				ratings: view.noRatings
					? []
					: ratings.map((key) => ({ key, value: rating(key) })),
				...(stat ? { stat } : {}),
				plays: plays.flatMap(({ play, shown }) =>
					play.trait === read.trait && play.good === good ? [shown] : [],
				),
			};
		});
	const season = g.get("season");
	const year0 = p.school?.year0 ?? p.collegeRecruitYear0;
	const classLabel =
		year0 === undefined
			? ""
			: collegeClassLabel({ collegeYear0: year0 }, season);
	const pick = classIn
		? 1 + ranking.findIndex((x) => x.pid === pid)
		: projected.shown.get(pid)?.pick;
	const draftYear =
		stored.tid === PLAYER.UNDRAFTED
			? stored.draft.year
			: (listedYear ?? projected.draftSeason ?? season);
	const pros = (
		await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
	).flatMap((pro) =>
		// (Not one picked before him in his own draft.)
		isSchoolTid(pro.tid) || pro.draft.year >= draftYear ? [] : [asShown(pro)],
	);
	const lines = men.flatMap((x) => {
		const his = x.pid === pid ? undefined : scoutLineOf(x);
		return his && his.season === line?.season ? [his] : [];
	});
	const seasons = seasonsOf(p, view);
	const recruited = p.recruitments?.find((x) => !x.transfer);
	const stars = recruited?.stars ?? p.school?.stars ?? p.collegeStars;
	return {
		pid,
		season: last(p.ratings).season,
		...(classLabel ? { classLabel } : {}),
		...(pick === undefined ? {} : { proj: { pick, lastPick: lastPickNow() } }),
		strengths: traitsOf(strengths, true),
		weaknesses: traitsOf(weaknesses, false),
		others: traitsOf(others),
		...(stars === undefined && recruited?.rank === undefined
			? {}
			: { recruit: { stars, rank: recruited?.rank } }),
		injuries: shownInjuries(p),
		outlook: await outlookOf(p, view, draftYear, pros),
		comps: view.noRatings ? [] : compsOf(p, view, pros, rules),
		seasons,
		...(seasons.length > 0 ? await splitsOf(pid, seasons.at(-1)!) : {}),
		ranks: ranksOf(line, lines),
		zones: zonesOf(line, lines),
		...(line ? { statsSeason: line.season } : {}),
	};
};
