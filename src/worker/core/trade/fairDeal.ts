import { PHASE } from "../../../common/constants.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import isUntradable from "./isUntradable.ts";
import summary from "./summary.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import type { TradeTeams } from "../../../common/types.ts";

// A trade between two human GMs' teams (a league mate's team in a shared
// league, another of your teams in multi-team mode), judged as BBGM judges any
// trade - each team by its own valueChange (needs, strategy) - on a calculator
// that favors neither team (ValueChangeCalculator's neutral), so every device
// of a shared league reads the same deal the same way.
//
// A deal is fair when the team that gains less from it still gains, give or
// take FAIR_SHARE of what changes hands (each piece counted at what it's
// worth, alone, to the team giving it up) and FAIR_FLOOR. Two teams that value
// pieces alike (same strategy, same needs) can rarely both gain, so a deal
// even to within a few percent of its size is as fair as a deal between them
// gets; and a deal of next to nothing, a bench player for nothing, is even
// though no percent of nothing covers it.

// How far from even a fair deal may be, as a share of what changes hands.
export const FAIR_SHARE = 0.05;

// And by this much more whatever its size, in trade value (a player one
// standard deviation better than the league's average is worth 1).
export const FAIR_FLOOR = 0.05;

// Most pieces balanceDeal adds.
const MAX_ADDED = 10;

// balanceDeal's starts: the best first pieces it builds a deal from.
const SEEDS = 4;

type Piece = { side: 0 | 1; kind: "pid" | "dpid"; id: number };

// Roster limits: a deal may not take a team past a limit it meets today (a
// team already over stays no further over). Offseason rosters run long in
// BBGM until the regular season, so only the maximum binds then.
const rosterSizes = async (teams: TradeTeams): Promise<[number, number]> => [
	(await idb.cache.players.indexGetAll("playersByTid", teams[0].tid)).length,
	(await idb.cache.players.indexGetAll("playersByTid", teams[1].tid)).length,
];

// How many players past the roster limits the deal takes the two teams, all
// told (0 if it keeps to them), and the first limit it breaks.
const rosterOverage = (
	teams: TradeTeams,
	sizes: [number, number],
): { over: number; issue?: string } => {
	const inSeason =
		g.get("phase") >= PHASE.REGULAR_SEASON && g.get("phase") <= PHASE.PLAYOFFS;
	const max = g.get("maxRosterSize");
	const min = g.get("minRosterSize");
	let over = 0;
	let issue: string | undefined;
	for (const i of [0, 1] as const) {
		const j = i === 0 ? 1 : 0;
		const before = sizes[i];
		const after = before - teams[i].pids.length + teams[j].pids.length;
		const name = `${g.get("teamInfoCache")[teams[i].tid]?.region} ${
			g.get("teamInfoCache")[teams[i].tid]?.name
		}`;
		if (after > before && after > max) {
			over += after - Math.max(before, max);
			issue ??= `This trade would put the ${name} over the maximum roster size (${max}).`;
		} else if (inSeason && after < before && after < min) {
			over += Math.min(before, min) - after;
			issue ??= `This trade would put the ${name} under the minimum roster size (${min}).`;
		}
	}
	return { over, issue };
};

export const rosterLimitIssue = async (
	teams: TradeTeams,
): Promise<string | undefined> =>
	rosterOverage(teams, await rosterSizes(teams)).issue;

// Why this deal can't be made now (salary cap rules, roster limits), or
// undefined if it can.
export const dealIssue = async (
	teams: TradeTeams,
): Promise<string | undefined> => {
	const s = await summary(teams);
	if (s.warning) {
		return s.warning;
	}
	return rosterLimitIssue(teams);
};

type Valuer = Pick<ValueChangeCalculator, "evaluate">;

const neutralValuer = () => new ValueChangeCalculator({ neutral: true });

// Each team's value change, from its own view (same order as teams).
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

const piecesOf = (teams: TradeTeams): Piece[] => {
	const pieces: Piece[] = [];
	for (const side of [0, 1] as const) {
		for (const id of teams[side].pids) {
			pieces.push({ side, kind: "pid", id });
		}
		for (const id of teams[side].dpids) {
			pieces.push({ side, kind: "dpid", id });
		}
	}
	return pieces;
};

// What a piece is worth, alone, to the team giving it up.
const costOf = async (
	teams: TradeTeams,
	piece: Piece,
	valuer: Valuer,
): Promise<number> => {
	const other = piece.side === 0 ? 1 : 0;
	const dv = await valuer.evaluate({
		tid: teams[piece.side].tid,
		pidsAdd: [],
		pidsRemove: piece.kind === "pid" ? [piece.id] : [],
		dpidsAdd: [],
		dpidsRemove: piece.kind === "dpid" ? [piece.id] : [],
		tradingPartnerTid: teams[other].tid,
	});
	return Math.max(0, -dv);
};

// How fair: at least 0 is fair (see FAIR_SHARE).
const fairnessOf = (dvs: [number, number], size: number) =>
	Math.min(dvs[0], dvs[1]) + FAIR_SHARE * size + FAIR_FLOOR;

export type Fairness = {
	// Each team's value change, from its own view (same order as teams).
	dvs: [number, number];
	fair: boolean;
};

export const dealFairness = async (
	teams: TradeTeams,
	valuer: Valuer = neutralValuer(),
): Promise<Fairness> => {
	const dvs = await evaluateDeal(teams, valuer);
	let size = 0;
	for (const piece of piecesOf(teams)) {
		size += await costOf(teams, piece, valuer);
	}
	return { dvs, fair: fairnessOf(dvs, size) >= 0 };
};

// Pieces either team could add: not in the deal, not ruled out on the Trade
// page (excluded, untouchable), tradable now - the pieces BBGM's makeItWork
// picks from.
const addablePieces = async (teams: TradeTeams): Promise<Piece[]> => {
	const pieces: Piece[] = [];
	for (const side of [0, 1] as const) {
		const t = teams[side];
		const players = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		for (const p of players) {
			if (
				!t.pids.includes(p.pid) &&
				!t.pidsExcluded.includes(p.pid) &&
				!isUntradable(p).untradable
			) {
				pieces.push({ side, kind: "pid", id: p.pid });
			}
		}
		const draftPicks = await idb.cache.draftPicks.indexGetAll(
			"draftPicksByTid",
			t.tid,
		);
		for (const dp of draftPicks) {
			if (!t.dpids.includes(dp.dpid) && !t.dpidsExcluded.includes(dp.dpid)) {
				pieces.push({ side, kind: "dpid", id: dp.dpid });
			}
		}
	}
	return pieces;
};

const withPiece = (teams: TradeTeams, piece: Piece): TradeTeams => {
	const next = helpers.deepCopy(teams);
	if (piece.kind === "pid") {
		next[piece.side].pids.push(piece.id);
	} else {
		next[piece.side].dpids.push(piece.id);
	}
	return next;
};

export type BalancedDeal = {
	teams: TradeTeams;
	// Each team's value change, from its own view (same order as teams).
	dvs: [number, number];
	// Pieces added to the deal it started from.
	added: number;
};

// What would make this deal work, between two human GMs' teams: BBGM's
// makeItWork forward selection, judged for both teams. The pieces already in
// the deal stay; pieces of either team are added one at a time, each time the
// one that brings the deal closest to fair, until it is fair - and of the
// pieces that would make it fair, the one leaving it most even, a deal that
// can be made (salary cap rules, roster limits) before one that can't. Roster
// limits are a rule of the search: no deal it tries takes a team further past
// one than the deal it started from.
//
// Forward selection alone strands itself when its first pick overshoots: a
// gap left smaller than any piece but too big to call fair. So it starts from
// each of the SEEDS best first pieces, and where adding a piece no longer
// helps, it may take an added piece back out or swap it for another. Of the
// fair deals found, a deal that can be made comes first, then the fewest
// pieces added, then the most even; and if none can be made, a piece more,
// fewer or swapped is tried on each for one that can. Undefined if none is
// fair.
export const balanceDeal = async (
	teams: TradeTeams,
	{ valuer = neutralValuer() }: { valuer?: Valuer } = {},
): Promise<BalancedDeal | undefined> => {
	let baseSize = 0;
	for (const piece of piecesOf(teams)) {
		baseSize += await costOf(teams, piece, valuer);
	}
	const addable = await addablePieces(teams);
	const cost: number[] = [];
	for (const piece of addable) {
		cost.push(await costOf(teams, piece, valuer));
	}

	// Roster limits bind the search: no deal it tries takes the teams further
	// past them than the deal it started from.
	const sizes = await rosterSizes(teams);
	const overage = rosterOverage(teams, sizes).over;
	const withinRosters = (added: number[]) => {
		const moving: [number[], number[]] = [
			[...teams[0].pids],
			[...teams[1].pids],
		];
		for (const index of added) {
			const piece = addable[index]!;
			if (piece.kind === "pid") {
				moving[piece.side].push(piece.id);
			}
		}
		const next: TradeTeams = [
			{ ...teams[0], pids: moving[0] },
			{ ...teams[1], pids: moving[1] },
		];
		return rosterOverage(next, sizes).over <= overage;
	};

	// A deal: the pieces added to it, as indexes into addable, ascending.
	type State = {
		added: number[];
		teams: TradeTeams;
		dvs: [number, number];
		fairness: number;
		even: number;
	};
	const known = new Map<string, State>();
	const stateOf = async (added: number[]): Promise<State> => {
		const sorted = added.toSorted((x, y) => x - y);
		const key = sorted.join(",");
		let state = known.get(key);
		if (!state) {
			let next = helpers.deepCopy(teams);
			let size = baseSize;
			for (const index of sorted) {
				next = withPiece(next, addable[index]!);
				size += cost[index]!;
			}
			const dvs = await evaluateDeal(next, valuer);
			state = {
				added: sorted,
				teams: next,
				dvs,
				fairness: fairnessOf(dvs, size),
				even: Math.min(dvs[0], dvs[1]),
			};
			known.set(key, state);
		}
		return state;
	};

	const canBeMade = new Map<State, boolean>();
	const madeOk = async (state: State) => {
		let ok = canBeMade.get(state);
		if (ok === undefined) {
			ok = (await dealIssue(state.teams)) === undefined;
			canBeMade.set(state, ok);
		}
		return ok;
	};

	// Of these deals, the fair one to take: most even, one that can be made
	// before one that can't.
	const pickFair = async (states: State[]) => {
		const fair = states
			.filter((x) => x.fairness >= 0)
			.toSorted((x, y) => y.even - x.even);
		for (const x of fair) {
			if (await madeOk(x)) {
				return x;
			}
		}
		return fair[0];
	};

	const adds = (state: State) =>
		state.added.length >= MAX_ADDED
			? []
			: addable
					.map((_, index) => [...state.added, index])
					.filter(
						(added) =>
							!state.added.includes(added.at(-1)!) && withinRosters(added),
					)
					.map((added) => stateOf(added));
	const takeBacks = (state: State) => {
		const out = [];
		for (const index of state.added) {
			const rest = state.added.filter((x) => x !== index);
			if (rest.length > 0 && withinRosters(rest)) {
				out.push(stateOf(rest));
			}
			for (let other = 0; other < addable.length; other++) {
				if (!state.added.includes(other) && withinRosters([...rest, other])) {
					out.push(stateOf([...rest, other]));
				}
			}
		}
		return out;
	};

	// One step: a fair deal if there is one, else the closest to fair if it's
	// closer than now.
	const step = async (current: State, moves: Promise<State>[]) => {
		const states = await Promise.all(moves);
		const fair = await pickFair(states);
		if (fair) {
			return fair;
		}
		let best: State | undefined;
		for (const x of states) {
			if (x.fairness > (best ?? current).fairness + 1e-9) {
				best = x;
			}
		}
		return best;
	};

	const climb = async (from: State) => {
		let current = from;
		for (let i = 0; i < 2 * MAX_ADDED && current.fairness < 0; i++) {
			const next =
				(await step(current, adds(current))) ??
				(await step(current, takeBacks(current)));
			if (!next) {
				return undefined;
			}
			current = next;
		}
		return current.fairness >= 0 ? current : undefined;
	};

	const start = await stateOf([]);
	if (start.fairness >= 0) {
		return { teams: start.teams, dvs: start.dvs, added: 0 };
	}

	const first = await Promise.all(adds(start));
	const fairNow = await pickFair(first);
	const found: State[] = fairNow ? [fairNow] : [];
	if (!fairNow) {
		const seeds = first
			.toSorted((x, y) => y.fairness - x.fairness)
			.slice(0, SEEDS);
		for (const seed of seeds) {
			const result = await climb(seed);
			if (result) {
				found.push(result);
			}
		}
	}

	// None of them can be made (salary cap rules, roster limits): one piece
	// more, fewer or swapped may make one that can, and is still fair.
	if (found.length > 0) {
		let anyOk = false;
		for (const x of found) {
			anyOk ||= await madeOk(x);
		}
		if (!anyOk) {
			for (const x of found.slice()) {
				const states = await Promise.all([...adds(x), ...takeBacks(x)]);
				const fair = states
					.filter((y) => y.fairness >= 0)
					.toSorted((y, z) => z.even - y.even);
				for (const y of fair) {
					if (await madeOk(y)) {
						found.push(y);
						break;
					}
				}
			}
		}
	}

	let best: State | undefined;
	let bestOk = false;
	for (const x of found) {
		const ok = await madeOk(x);
		if (
			!best ||
			(ok && !bestOk) ||
			(ok === bestOk &&
				(x.added.length < best.added.length ||
					(x.added.length === best.added.length && x.even > best.even)))
		) {
			best = x;
			bestOk = ok;
		}
	}

	return best
		? { teams: best.teams, dvs: best.dvs, added: best.added.length }
		: undefined;
};
