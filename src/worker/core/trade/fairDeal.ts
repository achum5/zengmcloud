import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import makeItWork from "./makeItWork.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import type { TradeTeams } from "../../../common/types.ts";

// A trade between two human GMs' teams (a league mate's team in a shared
// league, another of your teams in multi-team mode). There is no AI GM to
// satisfy, so BBGM's "What would make this deal work?" engine (makeItWork)
// runs on an even playing field: both teams judged by BBGM's trade values on
// one footing (ValueChangeCalculator's neutral - no AI markup, no difficulty,
// no team's strategy, the same answer on every device of a shared league).
// There what one team gains the other gives up, so the engine bringing the
// team the deal is offered to just past even brings both teams to it.
//
// A deal is even when the team that comes out ahead is ahead by no more than
// FAIR_SHARE of what changes hands (each piece counted at its trade value)
// and FAIR_FLOOR more.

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
): Promise<[number, number]> => {
	const dv = (i: 0 | 1) => {
		const j = i === 0 ? 1 : 0;
		return valuer.evaluate({
			tid: teams[i].tid,
			pidsAdd: teams[j].pids,
			pidsRemove: teams[i].pids,
			dpidsAdd: teams[j].dpids,
			dpidsRemove: teams[i].dpids,
			tradingPartnerTid: teams[j].tid,
		});
	};
	return [await dv(0), await dv(1)];
};

// What changes hands: each piece at what it's worth, alone, to the team
// giving it up.
const sizeOf = async (teams: TradeTeams, valuer: Valuer) => {
	let size = 0;
	for (const side of [0, 1] as const) {
		const other = side === 0 ? 1 : 0;
		const pieces = [
			...teams[side].pids.map((pid) => ({ pids: [pid], dpids: [] })),
			...teams[side].dpids.map((dpid) => ({ pids: [], dpids: [dpid] })),
		];
		for (const { pids, dpids } of pieces) {
			const dv = await valuer.evaluate({
				tid: teams[side].tid,
				pidsAdd: [],
				pidsRemove: pids,
				dpidsAdd: [],
				dpidsRemove: dpids,
				tradingPartnerTid: teams[other].tid,
			});
			size += Math.max(0, -dv);
		}
	}
	return size;
};

export type Evenness = {
	// Each team's value change (same order as teams).
	dvs: [number, number];
	// How far the deal leans to the second team, the one it is offered to:
	// half the gap between the two value changes (on the neutral footing, the
	// second team's own).
	lean: number;
	even: boolean;
};

export const dealEvenness = async (
	teams: TradeTeams,
	valuer: Valuer = neutralValuer(),
): Promise<Evenness> => {
	const dvs = await evaluateDeal(teams, valuer);
	const lean = (dvs[1] - dvs[0]) / 2;
	const size = await sizeOf(teams, valuer);
	return {
		dvs,
		lean,
		even: Math.abs(lean) <= FAIR_SHARE * size + FAIR_FLOOR,
	};
};

export type EvenDeal = Evenness & {
	teams: TradeTeams;
};

const numPieces = (teams: TradeTeams) =>
	teams[0].pids.length +
	teams[0].dpids.length +
	teams[1].pids.length +
	teams[1].dpids.length;

// What would make this deal work, between two human GMs' teams: BBGM's
// makeItWork on the neutral footing. The pieces already in the deal stay;
// pieces of either team are added - never one ruled out on the Trade page
// (the X column, untouchable) or one that can't be traded now - the way
// BBGM's engine adds them for an AI GM, and it stops as soon as the deal is
// even: the engine's own search cut short (its maxAssetsToAdd) after as few
// pieces as make it even, so nothing is thrown in past even. A deal already
// even is left as it is. Undefined if no pieces make it even.
export const evenDeal = async (
	teams: TradeTeams,
	{ valuer = neutralValuer() }: { valuer?: Valuer } = {},
): Promise<EvenDeal | undefined> => {
	const start = await dealEvenness(teams, valuer);
	if (start.even) {
		return { ...start, teams };
	}

	const search = (maxAssetsToAdd?: number) =>
		makeItWork(helpers.deepCopy(teams), {
			holdUserConstant: false,
			maxAssetsToAdd,
			valueChangeCalculator: valuer,
		});
	const found = await search();
	if (!found) {
		return;
	}
	const most = numPieces(found) - numPieces(teams);
	for (let max = 1; max <= most; max++) {
		const deal = max < most ? await search(max) : found;
		if (deal) {
			const evenness = await dealEvenness(deal, valuer);
			if (evenness.even) {
				return { ...evenness, teams: deal };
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
	for (const i of [0, 1] as const) {
		const j = i === 0 ? 1 : 0;
		const before = (
			await idb.cache.players.indexGetAll("playersByTid", teams[i].tid)
		).length;
		const after = before - teams[i].pids.length + teams[j].pids.length;
		const name = `${g.get("teamInfoCache")[teams[i].tid]?.region} ${
			g.get("teamInfoCache")[teams[i].tid]?.name
		}`;
		if (after > before && after > max) {
			return `This trade would put the ${name} over the maximum roster size (${max}).`;
		}
		if (inSeason && after < before && after < min) {
			return `This trade would put the ${name} under the minimum roster size (${min}).`;
		}
	}
};
