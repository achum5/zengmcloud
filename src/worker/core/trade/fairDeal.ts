import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import makeItWork from "./makeItWork.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import { destinationOf, tradeSides } from "../../../common/tradeSides.ts";
import type { TradeTeams } from "../../../common/types.ts";
import { workForAll, type Approach } from "./workForAll.ts";

// A trade between human GMs' teams (a league mate's team in a shared
// league, another of your teams in multi-team mode), two or more of them. There is no AI GM to
// satisfy, so BBGM's "What would make this deal work?" engine (makeItWork)
// runs on an even playing field: both teams judged by BBGM's trade values on
// one footing (ValueChangeCalculator's neutral - no AI markup, no difficulty,
// no team's strategy, the same answer on every device of a shared league).
// There what one team gains the others give up, so the engine bringing the
// teams the deal is offered to just past even brings every team to it.
//
// A deal is even when no team comes out ahead or behind by more than
// FAIR_SHARE of what changes hands on its side of it (each piece counted at its
// trade value) and FAIR_FLOOR more for each of the others.

// How far from even an even deal may be, as a share of what changes hands.
export const FAIR_SHARE = 0.05;

// And by this much more whatever its size, in trade value (a player one
// standard deviation better than the league's average is worth 1), so a
// deal of next to nothing, a bench player for nothing, is even though no
// share of nothing covers it.
export const FAIR_FLOOR = 0.05;

type Valuer = Pick<ValueChangeCalculator, "evaluate">;

const neutralValuer = () => new ValueChangeCalculator({ neutral: true });

// Each team's value change (same order as teams).
export const evaluateDeal = async (
	teams: TradeTeams,
	valuer: Valuer = neutralValuer(),
): Promise<number[]> => {
	const dvs = [];
	for (const [i, { tid, gives, gets }] of tradeSides(teams).entries()) {
		dvs.push(
			await valuer.evaluate({
				tid,
				pidsAdd: gets.pids,
				pidsRemove: gives.pids,
				dpidsAdd: gets.dpids,
				dpidsRemove: gives.dpids,
				tradingPartnerTid: teams[i === 0 ? 1 : 0].tid,
			}),
		);
	}
	return dvs;
};

// What changes hands on each team's side of it, given and got: each piece at
// what it's worth, alone, to the team giving it up.
const sizesOf = async (teams: TradeTeams, valuer: Valuer) => {
	const sizes = teams.map(() => 0);
	for (const [side, t] of teams.entries()) {
		for (const piece of ["pids", "dpids"] as const) {
			for (const id of t[piece]) {
				const toTid = destinationOf(teams, t, piece, id);
				const dv = await valuer.evaluate({
					tid: t.tid,
					pidsAdd: [],
					pidsRemove: piece === "pids" ? [id] : [],
					dpidsAdd: [],
					dpidsRemove: piece === "dpids" ? [id] : [],
					tradingPartnerTid: toTid,
				});
				const to = teams.findIndex(({ tid }) => tid === toTid);
				for (const i of [side, to]) {
					sizes[i]! += Math.max(0, -dv);
				}
			}
		}
	}
	return sizes;
};

export type Evenness = {
	// Each team's value change (same order as teams).
	dvs: number[];
	// How far the deal leans to each team: how much more it gains than the
	// teams in it do on average (of two, half the gap between them; on the
	// neutral footing, its own value change).
	leans: number[];
	// It's even for each team.
	evenFor: boolean[];
	even: boolean;
};

export const dealEvenness = async (
	teams: TradeTeams,
	valuer: Valuer = neutralValuer(),
	// The share of FAIR_SHARE and FAIR_FLOOR to allow.
	slack = 1,
): Promise<Evenness> => {
	const dvs = await evaluateDeal(teams, valuer);
	const average = dvs.reduce((sum, dv) => sum + dv, 0) / dvs.length;
	const leans = dvs.map((dv) => dv - average);
	const sizes = await sizesOf(teams, valuer);
	const evenFor = leans.map(
		(lean, i) =>
			Math.abs(lean) <=
			slack * (FAIR_SHARE * sizes[i]! + FAIR_FLOOR * (teams.length - 1)),
	);
	return { dvs, leans, evenFor, even: evenFor.every(Boolean) };
};

export type EvenDeal = Evenness & {
	teams: TradeTeams;
};

// How many pieces of `b` aren't in `a`, or go elsewhere in it.
const numMoved = (a: TradeTeams, b: TradeTeams) => {
	let n = 0;
	for (const [i, t] of b.entries()) {
		for (const piece of ["pids", "dpids"] as const) {
			n += t[piece].filter(
				(id) =>
					!a[i]![piece].includes(id) ||
					destinationOf(a, a[i]!, piece, id) !== destinationOf(b, t, piece, id),
			).length;
		}
	}
	return n;
};

// What would make a deal work for another human GM's team (workForAll.ts):
// BBGM's makeItWork on the neutral footing. The pieces already in the deal
// stay; pieces of either team are added - never one ruled out on the Trade page
// (the X column, untouchable) or one that can't be traded now - the way
// BBGM's engine adds them for an AI GM, and it stops as soon as the deal is
// even: the engine's own search cut short (its maxAssetsToAdd) after as few
// pieces as make it even, so nothing is thrown in past even. A deal already
// even is left as it is. Undefined if no pieces make it even.
export const evenFooting = (
	valuer: Valuer = neutralValuer(),
	slack = 1,
): Approach => {
	const happy = async (teams: TradeTeams, side: number) =>
		(await dealEvenness(teams, valuer, slack)).evenFor[side]!;
	return {
		lean: async (teams, side) => (await evaluateDeal(teams, valuer))[side]!,
		happy,
		workOut: async (teams, side, passOn) => {
			if (await happy(teams, side)) {
				return teams;
			}
			const search = (maxAssetsToAdd?: number) =>
				makeItWork(teams, {
					holdUserConstant: false,
					maxAssetsToAdd,
					passOn,
					side,
					valueChangeCalculator: valuer,
				});
			const found = await search();
			if (!found) {
				return;
			}
			const most = numMoved(teams, found);
			for (let max = 1; max <= most; max++) {
				const deal = max < most ? await search(max) : found;
				if (deal && (await happy(deal, side))) {
					return deal;
				}
			}
		},
	};
};

// The same for a deal where every team is a human GM's, of two or more: made
// even for all of them, the user's too.
export const evenDeal = async (
	teams: TradeTeams,
	{ valuer = neutralValuer() }: { valuer?: Valuer } = {},
): Promise<EvenDeal | undefined> => {
	// A little to each of several others, and it may not be even for the user's
	// own: then those are held to their part of the slack.
	const numOthers = teams.length - 1;
	for (const slack of numOthers > 1 ? [1, 1 / numOthers] : [1]) {
		const approach = evenFooting(valuer, slack);
		const worked = await workForAll(
			teams,
			teams.slice(1).map(() => approach),
		);
		if (worked.teams) {
			const evenness = await dealEvenness(worked.teams, valuer);
			if (evenness.even) {
				return { ...evenness, teams: worked.teams };
			}
		}
	}
};

// A roster limit the deal breaks, if any: a team taken past the maximum
// roster size, or (in season) under the minimum, that wasn't already. Offseason
// rosters run long in BBGM until the regular season, so only the maximum
// counts then.
export const rosterLimitIssue = async (
	teams: TradeTeams,
): Promise<string | undefined> => {
	const inSeason =
		g.get("phase") >= PHASE.REGULAR_SEASON && g.get("phase") <= PHASE.PLAYOFFS;
	const max = g.get("maxRosterSize");
	const min = g.get("minRosterSize");
	for (const { tid, gives, gets } of tradeSides(teams)) {
		const before = (await idb.cache.players.indexGetAll("playersByTid", tid))
			.length;
		const after = before - gives.pids.length + gets.pids.length;
		const name = `${g.get("teamInfoCache")[tid]?.region} ${
			g.get("teamInfoCache")[tid]?.name
		}`;
		if (after > before && after > max) {
			return `This trade would put the ${name} over the maximum roster size (${max}).`;
		}
		if (inSeason && after < before && after < min) {
			return `This trade would put the ${name} under the minimum roster size (${min}).`;
		}
	}
};
