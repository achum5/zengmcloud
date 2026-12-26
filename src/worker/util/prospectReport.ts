import {
	collegeClassLabel,
	isCollegeGid,
	isSchoolTid,
	sidOfTid,
} from "../../common/college.ts";
import type { CollegeGame } from "../../common/collegeTypes.ts";
import type { ScoutPlay } from "../../common/scoutTape.ts";
import {
	readProspect,
	SCOUT_TRAITS,
	type ScoutRead,
	type ScoutTrait,
} from "../../common/scoutTraits.ts";
import type { Player } from "../../common/types.ts";
import { last } from "../../common/utils.ts";
import { lastPickNow } from "../core/collegeLevel/draftClass.ts";
import {
	isScoutable,
	scoutBoard,
	scoutLineOf,
	scoutRatedOf,
	scoutViewOf,
	shownRatingsOf,
	type ScoutLine,
	type ScoutView,
} from "../core/collegeLevel/scouting.ts";
import { projectCollegeProspects } from "../core/collegeLevel/draftClass.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { getLiveGate } from "./liveGameGate.ts";
import { getLiveShown } from "./liveGameShown.ts";
import { coarseRules } from "./proCollege.ts";

// A PROSPECT'S SCOUTING REPORT, laid out the way draft outlets' are (ESPN's
// and DraftExpress's strengths and weaknesses videos, The Ringer's and No
// Ceilings' guides, CBS's and SI's boards - what they have in common): where
// he's projected, his strengths and then his weaknesses, each a part of his
// game with the number behind it, his place among prospects and the plays
// that show it; how he scores, by zone; and a pro he plays like. Numbers and
// plays only: nothing written.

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
	pctl?: number;
};

export type ProspectReport = {
	pid: number;
	season: number;
	classLabel?: string;
	proj?: { pick: number; lastPick: number };
	strengths: ReportTrait[];
	weaknesses: ReportTrait[];
	zones: ReportZone[];
	statsSeason?: number;
	comp?: { pid: number; name: string; tid: number; abbrev: string };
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
// Enough shots from a zone to be held up against anybody's.
const ZONE_MIN_ATT = 25;

const zonesOf = (
	line: ScoutLine | undefined,
	board: readonly (ScoutLine | undefined)[],
): ReportZone[] =>
	line && line.fga! > 0
		? ZONES.map(({ label, made, att }) => {
				const m = line[made] ?? 0;
				const a = line[att] ?? 0;
				const others =
					a >= ZONE_MIN_ATT
						? board.flatMap((x) =>
								x && x !== line && (x[att] ?? 0) >= ZONE_MIN_ATT
									? [x[made]! / x[att]!]
									: [],
							)
						: [];
				const below = others.filter((x) => x < m / a).length;
				return {
					label,
					made: m,
					att: a,
					...(att === "fta" ? {} : { share: a / line.fga! }),
					...(others.length >= 10
						? {
								pctl: Math.min(
									99,
									Math.max(1, Math.round((100 * below) / others.length)),
								),
							}
						: {}),
				};
			})
		: [];

// A PRO HE PLAYS LIKE: his size, his ratings high and low in the same places,
// about as good as he could be.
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
const compOf = async (
	p: Player,
	view: ScoutView,
): Promise<ProspectReport["comp"]> => {
	const shapeOf = (x: Player) => {
		const rating = shownRatingsOf(x, view.coarse);
		const scale = view.coarse ? 10 : 1;
		const values = COMP_RATINGS.map((key) => scale * rating(key));
		const mean = values.reduce((sum, v) => sum + v, 0) / values.length;
		return {
			hgt: scale * rating("hgt"),
			ovr: scale * rating("ovr"),
			pot: scale * rating("pot"),
			shape: values.map((v) => v - mean),
		};
	};
	const his = shapeOf(p);
	let best: { p: Player; d: number } | undefined;
	for (const pro of await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	])) {
		if (isSchoolTid(pro.tid)) {
			continue;
		}
		const x = shapeOf(pro);
		let d =
			COMP_HGT_W * (x.hgt - his.hgt) ** 2 + COMP_OVR_W * (x.ovr - his.pot) ** 2;
		for (const [i, v] of x.shape.entries()) {
			d += (v - his.shape[i]!) ** 2;
		}
		if (!best || d < best.d || (d === best.d && pro.pid < best.p.pid)) {
			best = { p: pro, d };
		}
	}
	return best
		? {
				pid: best.p.pid,
				name: `${best.p.firstName} ${best.p.lastName}`,
				tid: best.p.tid,
				abbrev: g.get("teamInfoCache")[best.p.tid]?.abbrev ?? "",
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
	const listed =
		(stored.tid < 0 && !stored.school) ||
		projected.shown.has(pid) ||
		[...projected.classes.values()].some((men) =>
			men.some((x) => x.pid === pid),
		);
	const board = await scoutBoard();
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
	const { strengths, weaknesses } = readProspect(
		scoutRatedOf(p, view),
		men.map((x) => scoutRatedOf(x, view)),
	);
	const line = scoutLineOf(p);
	const plays = await playsOf(pid);
	const rating = shownRatingsOf(p, view.coarse);
	const traitsOf = (reads: ScoutRead[], good: boolean): ReportTrait[] =>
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
	const pick = projected.shown.get(pid)?.pick;
	const comp = view.noRatings ? undefined : await compOf(p, view);
	return {
		pid,
		season: last(p.ratings).season,
		...(classLabel ? { classLabel } : {}),
		...(pick === undefined ? {} : { proj: { pick, lastPick: lastPickNow() } }),
		strengths: traitsOf(strengths, true),
		weaknesses: traitsOf(weaknesses, false),
		zones: zonesOf(
			line,
			men.map((x) => (x === p ? line : scoutLineOf(x))),
		),
		...(line ? { statsSeason: line.season } : {}),
		...(comp ? { comp } : {}),
	};
};
