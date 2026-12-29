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
import type { Holdings, SmartView } from "./worth.ts";

// WHY EACH TEAM MADE A TRADE (owner, 2026-12-29: "some explanation by each of
// the two teams as if they're talking to the media on each trade page ... So
// you can see the legit reason each team does the trade"). What a smart CPU
// team went by when it said yes - its title chances before and after, what
// each player does for them, who might leave, what the market pays - read off
// the view it judged the deal on, just before the deal is made: afterwards the
// rosters have changed. Saved with the trade (event.reasons) and put in words
// when its page is opened (util/tradeExplanation.ts). Presentation only:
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

const byValue = (a: Player, b: Player) => b.value - a.value || a.pid - b.pid;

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
	return {
		from: outlookSeason(outlook, 0),
		before: titlesOn(view, tid, held),
		after: titlesOn(view, tid, after),
		price: round(got - given, 4),
		record: await recordNow(tid),
		gets: get.players.map((p) =>
			playerOf(p, view.useOfNow(tid, one(p), between), after.players),
		),
		gives: give.players.map((p) => ({
			...playerOf(p, view.useOfNow(tid, one(p), held), held.players),
			seasons: new Set(
				p.stats
					.filter((row) => row.tid === tid && ((row.gp ?? 0) > 0 || inSeason))
					.map((row) => row.season),
			).size,
		})),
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
	};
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
