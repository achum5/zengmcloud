import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import isUntradable from "./isUntradable.ts";
import summary from "./summary.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import type { TradeTeams } from "../../../common/types.ts";

// The even deal between two teams that each put up pieces they'd give up: of
// every combination of those pieces, the one closest to even - judged as
// BBGM judges any trade, each team by its own valueChange (needs, strategy),
// on a calculator that favors neither team (ValueChangeCalculator's neutral).
// "Closest to even" is the deal where the team that gains less gains the
// most: max over deals of min(dv0, dv1) - judged against the size of the deal
// (SIZE_CREDIT), so swapping two late picks, perfectly even and pointless,
// doesn't beat a real deal of the pieces put up that is even to within a few
// percent of what changes hands. Both sides give at least one piece;
// the deal must pass the salary cap rules (trade.summary's warning) and leave
// neither roster past a limit it meets today.

export type EvenDealPool = {
	tid: number;
	pids: number[];
	dpids: number[];
};

export type EvenDeal = {
	teams: TradeTeams;
	// Each team's value change, from its own view (same order as teams).
	dvs: [number, number];
};

type Piece = { kind: "pid" | "dpid"; id: number };

// A deal is a set of pieces from each side, as indexes into the pools.
type State = [number[], number[]];

// Most pieces a side gives in one deal.
const MAX_PER_SIDE = 5;

// Blocks this small are searched in full: every combination of their pieces.
const EXHAUSTIVE_MAX = 4096;

// Bigger ones: every one- and two-piece-a-side deal, then climbs from this
// many of the best of them.
const SEEDS = 8;

// A deal's score is min(dv0, dv1) plus this share of its size: what its pieces
// are worth to the teams giving them up (each alone). Under 1, so evening a
// deal up always counts for more than making it bigger: a deal may be this
// far from even, relative to what's traded, to beat a smaller one.
export const SIZE_CREDIT = 0.05;

// Pieces of a pool that can be traded now.
const tradablePieces = async (pool: EvenDealPool): Promise<Piece[]> => {
	const pieces: Piece[] = [];
	for (const pid of new Set(pool.pids)) {
		const p = await idb.cache.players.get(pid);
		if (p && p.tid === pool.tid && !isUntradable(p).untradable) {
			pieces.push({ kind: "pid", id: pid });
		}
	}
	for (const dpid of new Set(pool.dpids)) {
		const dp = await idb.cache.draftPicks.get(dpid);
		if (dp && dp.tid === pool.tid) {
			pieces.push({ kind: "dpid", id: dpid });
		}
	}
	return pieces;
};

const toTeams = (
	tids: [number, number],
	pieces: [Piece[], Piece[]],
	state: State,
): TradeTeams => {
	const side = (i: 0 | 1) => {
		const chosen = state[i].map((index) => pieces[i][index]!);
		return {
			tid: tids[i],
			pids: chosen.filter((x) => x.kind === "pid").map((x) => x.id),
			pidsExcluded: [],
			dpids: chosen.filter((x) => x.kind === "dpid").map((x) => x.id),
			dpidsExcluded: [],
		};
	};
	return [side(0), side(1)];
};

// Roster limits: a deal may not take a team past a limit it meets today (a
// team already over stays no further over). Offseason rosters run long in
// BBGM until the regular season, so only the maximum binds then.
export const rosterLimitIssue = async (
	teams: TradeTeams,
): Promise<string | undefined> => {
	const inSeason =
		g.get("phase") >= PHASE.REGULAR_SEASON && g.get("phase") <= PHASE.PLAYOFFS;
	for (const i of [0, 1] as const) {
		const j = i === 0 ? 1 : 0;
		const before = (
			await idb.cache.players.indexGetAll("playersByTid", teams[i].tid)
		).length;
		const after = before - teams[i].pids.length + teams[j].pids.length;
		const name = `${g.get("teamInfoCache")[teams[i].tid]?.region} ${
			g.get("teamInfoCache")[teams[i].tid]?.name
		}`;
		const max = g.get("maxRosterSize");
		if (after > before && after > max) {
			return `This trade would put the ${name} over the maximum roster size (${max}).`;
		}
		const min = g.get("minRosterSize");
		if (inSeason && after < before && after < min) {
			return `This trade would put the ${name} under the minimum roster size (${min}).`;
		}
	}
	return undefined;
};

// Why this deal can't be made now (salary cap rules, roster limits), or
// undefined if it can.
export const evenDealIssue = async (
	teams: TradeTeams,
): Promise<string | undefined> => {
	const s = await summary(teams);
	if (s.warning) {
		return s.warning;
	}
	return rosterLimitIssue(teams);
};

export const evaluateDeal = async (
	teams: TradeTeams,
	valuer: Pick<ValueChangeCalculator, "evaluate"> = new ValueChangeCalculator({
		neutral: true,
	}),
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

const keyOf = (state: State) =>
	`${state[0].toSorted((a, b) => a - b).join(",")}|${state[1]
		.toSorted((a, b) => a - b)
		.join(",")}`;

const numPieces = (state: State) => state[0].length + state[1].length;

export const findEvenDeal = async (
	pools: [EvenDealPool, EvenDealPool],
	{
		valuer = new ValueChangeCalculator({ neutral: true }),
	}: {
		valuer?: Pick<ValueChangeCalculator, "evaluate">;
	} = {},
): Promise<EvenDeal | undefined> => {
	const tids: [number, number] = [pools[0].tid, pools[1].tid];
	const pieces: [Piece[], Piece[]] = [
		await tradablePieces(pools[0]),
		await tradablePieces(pools[1]),
	];
	if (pieces[0].length === 0 || pieces[1].length === 0) {
		return undefined;
	}

	// What each piece is worth to the team giving it up, alone.
	const cost: [number[], number[]] = [[], []];
	for (const i of [0, 1] as const) {
		for (let index = 0; index < pieces[i].length; index++) {
			const alone: State = i === 0 ? [[index], []] : [[], [index]];
			const dvs = await evaluateDeal(toTeams(tids, pieces, alone), valuer);
			cost[i][index] = Math.max(0, -dvs[i]);
		}
	}

	type Scored = { state: State; dvs: [number, number]; score: number };
	const seen = new Map<string, Scored>();
	const score = async (state: State): Promise<Scored> => {
		const key = keyOf(state);
		const known = seen.get(key);
		if (known) {
			return known;
		}
		const dvs = await evaluateDeal(toTeams(tids, pieces, state), valuer);
		let size = 0;
		for (const i of [0, 1] as const) {
			for (const index of state[i]) {
				size += cost[i][index]!;
			}
		}
		const scored = {
			state,
			dvs,
			score: Math.min(dvs[0], dvs[1]) + SIZE_CREDIT * size,
		};
		seen.set(key, scored);
		return scored;
	};

	// The best deal that can be made: checked only when it would be the best.
	let best: Scored | undefined;
	const validity = new Map<string, boolean>();
	const consider = async (scored: Scored) => {
		if (
			best &&
			(scored.score < best.score ||
				(scored.score === best.score &&
					numPieces(scored.state) >= numPieces(best.state)))
		) {
			return;
		}
		const key = keyOf(scored.state);
		let ok = validity.get(key);
		if (ok === undefined) {
			ok =
				(await evenDealIssue(toTeams(tids, pieces, scored.state))) ===
				undefined;
			validity.set(key, ok);
		}
		if (ok) {
			best = scored;
		}
	};

	// Subsets of a side, as indexes, from size 1 up to max.
	const subsets = (n: number, max: number): number[][] => {
		const out: number[][] = [];
		const walk = (start: number, current: number[]) => {
			if (current.length > 0) {
				out.push(current);
			}
			if (current.length === max) {
				return;
			}
			for (let index = start; index < n; index++) {
				walk(index + 1, [...current, index]);
			}
		};
		walk(0, []);
		return out;
	};

	const full = [
		subsets(pieces[0].length, MAX_PER_SIDE),
		subsets(pieces[1].length, MAX_PER_SIDE),
	] as const;
	if (full[0].length * full[1].length <= EXHAUSTIVE_MAX) {
		for (const side0 of full[0]) {
			for (const side1 of full[1]) {
				await consider(await score([side0, side1]));
			}
		}
		return best
			? { teams: toTeams(tids, pieces, best.state), dvs: best.dvs }
			: undefined;
	}

	const seeds: Scored[] = [];
	for (const side0 of subsets(pieces[0].length, 2)) {
		for (const side1 of subsets(pieces[1].length, 2)) {
			if (side0.length + side1.length > 3) {
				continue;
			}
			const scored = await score([side0, side1]);
			seeds.push(scored);
			await consider(scored);
		}
	}
	seeds.sort((x, y) => y.score - x.score);

	// From the best of them, one piece at a time: add a piece to either side,
	// take one off, or swap one for another, while the deal gets more even.
	const neighbors = (state: State): State[] => {
		const out: State[] = [];
		for (const i of [0, 1] as const) {
			const inDeal = new Set(state[i]);
			const out_ = pieces[i]
				.map((_, index) => index)
				.filter((index) => !inDeal.has(index));
			const other = state[i === 0 ? 1 : 0];
			const withSide = (side: number[]): State =>
				i === 0 ? [side, other] : [other, side];
			if (state[i].length < MAX_PER_SIDE) {
				for (const index of out_) {
					out.push(withSide([...state[i], index]));
				}
			}
			if (state[i].length > 1) {
				for (const index of state[i]) {
					out.push(withSide(state[i].filter((x) => x !== index)));
				}
			}
			for (const index of state[i]) {
				for (const replacement of out_) {
					out.push(
						withSide(state[i].map((x) => (x === index ? replacement : x))),
					);
				}
			}
		}
		return out;
	};

	for (const seed of seeds.slice(0, SEEDS)) {
		let current = seed;
		for (let step = 0; step < 2 * MAX_PER_SIDE; step++) {
			let next: Scored | undefined;
			for (const state of neighbors(current.state)) {
				const scored = await score(state);
				await consider(scored);
				if (
					scored.score > current.score + 1e-9 &&
					(!next || scored.score > next.score)
				) {
					next = scored;
				}
			}
			if (!next) {
				break;
			}
			current = next;
		}
	}

	if (!best) {
		return undefined;
	}
	return {
		teams: toTeams(tids, pieces, best.state),
		dvs: best.dvs,
	};
};
