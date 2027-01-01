import { isSchoolTid } from "../../../common/college.ts";
import { PHASE } from "../../../common/constants.ts";
import type {
	Player,
	TradeReasons,
	TradeReasonsPlayer,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { contractOf } from "../realisticFrontOffice/contractOf.ts";
import {
	curveAt,
	curvesFor,
	ensureRetention,
	outlookSeason,
	projectPlayer,
	retentionOf,
	teamStrengths,
} from "../realisticFrontOffice/outlook.ts";
import {
	synergyCompositeRating,
	synergySkillCounts,
	type SynergySkills,
} from "../GameSim.basketball/synergy.ts";
import { biddersNow } from "./rumors.ts";
import type { Holdings, SmartView } from "./worth.ts";

// WHY EACH TEAM MADE A TRADE (owner, 2026-12-29: "some explanation by each of
// the two teams as if they're talking to the media on each trade page ... So
// you can see the legit reason each team does the trade"). What a smart CPU
// team went by when it said yes - its title chances before and after, what
// each player does for them, who might leave, what the market pays - read off
// the view it judged the deal on, just before the deal is made: afterwards the
// rosters have changed. Saved with the trade (event.reasons) and put in words
// when its page is opened (util/tradeStatements). Presentation only:
// nothing any team decides by, and no Math.random.

// Seasons of title chances kept.
const SEASONS = 8;
const NONE: Holdings = { players: [], picks: [] };

const round = (x: number, places: number) => {
	const k = 10 ** places;
	return Math.round(x * k) / k;
};

// A team's season so far, or the last one when this one has hardly begun or is
// still to come.
const MIN_GAMES = 10;
const recordNow = async (tid: number): Promise<TradeReasons["record"]> => {
	const season = g.get("season");
	for (const s of [season, season - 1]) {
		const row = await idb.merged.teamSeasons.getByTidSeason(tid, s);
		if (row && row.won + row.lost >= MIN_GAMES) {
			return { season: s, won: row.won, lost: row.lost };
		}
	}
};

const titlesOn = (view: SmartView, tid: number, h: Holdings) => {
	const [cut] = view.afterCuts(tid, h);
	const { title } = curvesFor(view.outlook, tid);
	return teamStrengths(view.outlook, tid, cut.players, cut.picks)
		.slice(0, SEASONS)
		.map((s, y) => round(curveAt(title[y]!, s), 4));
};

// A SKILL HE BRINGS THAT THE REST OF ITS ROTATION IS SHORT OF: the strength the
// team judged the deal by counts its lineups' synergy (strength.ts), which a
// second ball handler or a first rim protector lifts and a fourth doesn't. How
// many of each a lineup wants is the synergy's own (synergy.ts): one of most,
// two shooters.
const ROTATION = 8;
const WANTED: Partial<Record<keyof SynergySkills, number>> = {
	Di: 1,
	B: 1,
	Ps: 1,
	"3": 2,
	R: 1,
	Dp: 1,
	Po: 1,
};
const fillsFor = (p: Player, roster: readonly Player[]) => {
	const others = roster
		.filter((x) => x.pid !== p.pid && x.injury.gamesRemaining < LONG_HURT)
		.sort(byValue)
		.slice(0, ROTATION - 1);
	const has = synergySkillCounts(
		others.map((x) => ({
			compositeRating: synergyCompositeRating(x.ratings.at(-1)!),
		})),
	);
	const skills = p.ratings.at(-1)!.skills;
	return (Object.keys(WANTED) as (keyof SynergySkills)[])
		.filter((skill) => skills.includes(skill))
		.map((skill) => ({ skill, short: WANTED[skill]! - has[skill] }))
		.filter(({ short }) => short > 0.5)
		.sort((a, b) => b.short - a.short)[0]?.skill;
};

// Out this many games is long.
const LONG_HURT = 15;
// Days to the deadline that make a deal a deadline deal.
const DEADLINE_NEAR = 10;

const lineOf = (p: Player): TradeReasonsPlayer["line"] => {
	const season = g.get("season");
	for (const s of [season, season - 1]) {
		const rows = p.stats.filter(
			(row) => row.season === s && !row.playoffs && !isSchoolTid(row.tid),
		);
		const sum = (key: string) =>
			rows.reduce(
				(total, row) => total + (((row as any)[key] as number) ?? 0),
				0,
			);
		const gp = sum("gp");
		if (gp >= MIN_GAMES) {
			return {
				season: s,
				pts: round(sum("pts") / gp, 1),
				reb: round((sum("orb") + sum("drb")) / gp, 1),
				ast: round(sum("ast") / gp, 1),
			};
		}
	}
};

const seasonsWith = (p: Player, tid: number) =>
	new Set(
		p.stats
			.filter((row) => row.tid === tid && (row.gp ?? 0) > 0)
			.map((row) => row.season),
	);

// How the team that has him got him.
const cameTo = (p: Player, tid: number): TradeReasonsPlayer["came"] => {
	const last = p.transactions?.findLast((row) => row.type !== "godMode");
	if (last?.tid !== tid) {
		return undefined;
	}
	switch (last.type) {
		case "draft":
			return { how: "draft", season: last.season, pick: last.pickNum };
		case "trade":
			return { how: "trade", season: last.season };
		case "freeAgent":
			return { how: "signed", season: last.season };
		default:
			return undefined;
	}
};

const lastSeasonOf = async (tid: number): Promise<TradeReasons["last"]> => {
	const over = g.get("phase") > PHASE.PLAYOFFS;
	const season = g.get("season") - (over ? 0 : 1);
	const row = await idb.merged.teamSeasons.getByTidSeason(tid, season);
	if (row && row.won + row.lost > 0) {
		return {
			season,
			rounds: row.playoffRoundsWon,
			of: g.get("numGamesPlayoffSeries", season).length,
		};
	}
};

const lastTenOf = async (tid: number): Promise<TradeReasons["ten"]> => {
	if (g.get("phase") !== PHASE.REGULAR_SEASON) {
		return undefined;
	}
	const row = await idb.merged.teamSeasons.getByTidSeason(tid, g.get("season"));
	if (row && row.lastTen.length >= 10) {
		const won = row.lastTen.filter((x) => x === 1).length;
		return { won, lost: row.lastTen.length - won };
	}
};

const daysToDeadline = (view: SmartView) => {
	const deadline = view.outlook.deadline;
	return g.get("phase") === PHASE.REGULAR_SEASON &&
		deadline &&
		deadline.daysToDeadline <= DEADLINE_NEAR
		? Math.max(0, Math.round(deadline.daysToDeadline))
		: undefined;
};

const byValue = (a: Player, b: Player) => b.value - a.value || a.pid - b.pid;

// Whose injury a team acts on: one of its best.
const HURT_RANK = 5;

// Kept with the trade for good: nothing undefined or empty is.
const tidy = <T extends object>(x: T): T => {
	for (const [key, value] of Object.entries(x)) {
		if (
			value === undefined ||
			(Array.isArray(value) && key === "rings" && value.length === 0)
		) {
			delete (x as any)[key];
		}
	}
	return x;
};

const sideOf = async (
	view: SmartView,
	tid: number,
	partner: number,
	give: Holdings,
	get: Holdings,
	leagueRanks: ReadonlyMap<number, number>,
	why?: TradeReasons["why"],
): Promise<TradeReasons> => {
	const { outlook } = view;
	const season = g.get("season");
	await ensureRetention(outlook, give.players, tid);
	await view.dealWorth(tid, partner, give, get);
	const held = view.heldNow(tid);
	const after = view.swappedFrom(held, give, get);
	// What it keeps in between: what each player it gets adds to.
	const between = view.swappedFrom(held, give, NONE);
	const inSeason = g.get("phase") <= PHASE.PLAYOFFS;

	const playerOf = (p: Player, use: number, roster: readonly Player[]) => {
		const { ovr } = projectPlayer(p, season);
		const row: TradeReasonsPlayer = {
			pid: p.pid,
			age: season - p.born.year,
			use: round(use, 4),
			rank: [...roster].sort(byValue).indexOf(p) + 1,
			leagueRank: leagueRanks.get(p.pid) ?? 0,
			growth: round((ovr[3] ?? 0) - (ovr[0] ?? 0), 1),
			pos: p.ratings.at(-1)!.pos,
			line: lineOf(p),
			skills: [...p.ratings.at(-1)!.skills],
			stars: p.awards.filter((x) => x.type === "All-Star").length || undefined,
			mvps:
				p.awards.filter(
					(x) =>
						"name" in x && x.name === "Most Valuable Player" && x.rank === 1,
				).length || undefined,
			hurt:
				p.injury.gamesRemaining >= LONG_HURT
					? p.injury.gamesRemaining
					: undefined,
		};
		if (contractOf(p).exp <= season) {
			row.stay = round(retentionOf(outlook, p.pid, tid), 2);
		}
		return row;
	};
	const one = (p: Player): Holdings => ({ players: [p], picks: [] });
	const { got, given } = view.dealPartsNow(tid, partner, give, get);
	const best = [...after.players].sort(byValue)[0];
	const picks = [...give.picks, ...get.picks].filter((dp) => dp.pick > 0);
	const firsts = after.picks
		.filter((dp) => dp.round === 1 && typeof dp.season === "number")
		.map((dp) => dp.season as number);
	const hurt = after.players
		.filter((p) => inSeason && p.injury.gamesRemaining >= LONG_HURT)
		.sort(byValue)
		.find(
			(p) =>
				!get.players.includes(p) &&
				[...after.players].sort(byValue).indexOf(p) < HURT_RANK,
		);
	// A salary the deal wouldn't be allowed without.
	const matches = (p: Player) => {
		const without = {
			players: give.players.filter((x) => x !== p),
			picks: give.picks,
		};
		return (
			give.players.length > 1 &&
			!(
				view.salariesWork(tid, without, get) &&
				view.salariesWork(partner, get, without)
			)
		);
	};
	const star = [...give.players].sort(byValue)[0];
	return tidy({
		from: outlookSeason(outlook, 0),
		before: titlesOn(view, tid, held),
		after: titlesOn(view, tid, after),
		price: round(got - given, 4),
		record: await recordNow(tid),
		gets: get.players.map((p) =>
			tidy({
				...playerOf(p, view.useOfNow(tid, one(p), between), after.players),
				fills: fillsFor(p, after.players),
				before: seasonsWith(p, tid).size || undefined,
			}),
		),
		gives: give.players.map((p) =>
			tidy({
				...playerOf(p, view.useOfNow(tid, one(p), held), held.players),
				seasons: new Set(
					p.stats
						.filter((row) => row.tid === tid && ((row.gp ?? 0) > 0 || inSeason))
						.map((row) => row.season),
				).size,
				rings: p.awards
					.filter(
						(x) =>
							x.type === "Won Championship" &&
							seasonsWith(p, tid).has(x.season),
					)
					.map((x) => x.season),
				came: cameTo(p, tid),
				match: matches(p) ? (true as const) : undefined,
			}),
		),
		wanted: star ? biddersNow(star.pid) : undefined,
		firsts:
			firsts.length > 0
				? { n: firsts.length, through: Math.max(...firsts) }
				: undefined,
		last: await lastSeasonOf(tid),
		ten: await lastTenOf(tid),
		hurt: hurt
			? {
					name: `${hurt.firstName} ${hurt.lastName}`,
					games: hurt.injury.gamesRemaining,
				}
			: undefined,
		deadline: daysToDeadline(view),
		...(picks.length > 0
			? { picks: Object.fromEntries(picks.map((dp) => [dp.dpid, dp.pick])) }
			: undefined),
		...(best
			? {
					best: {
						pid: best.pid,
						name: `${best.firstName} ${best.lastName}`,
						age: season - best.born.year,
					},
				}
			: undefined),
		...(why ? { why } : undefined),
	});
};

// Both sides' reasons for a deal about to be made, the first team giving
// `giveA` for `giveB`; none for a side in `not`. The view must have read every
// team (SmartView.prime).
export const tradeReasons = async (
	view: SmartView,
	tidA: number,
	tidB: number,
	giveA: Holdings,
	giveB: Holdings,
	{
		whyA,
		only,
	}: {
		// Why the first team made it, if not for what came back.
		whyA?: TradeReasons["why"];
		only?: number;
	} = {},
): Promise<[TradeReasons | undefined, TradeReasons | undefined]> => {
	const leagueRanks = new Map(
		[...view.outlook.teams.keys()]
			.flatMap((tid) => view.heldNow(tid).players)
			.sort(byValue)
			.map((p, i) => [p.pid, i + 1]),
	);
	const side = (
		tid: number,
		partner: number,
		give: Holdings,
		get: Holdings,
		why?: TradeReasons["why"],
	) =>
		only === undefined || only === tid
			? sideOf(view, tid, partner, give, get, leagueRanks, why)
			: undefined;
	return [
		await side(tidA, tidB, giveA, giveB, whyA),
		await side(tidB, tidA, giveB, giveA),
	];
};
