import type { SportsbookMarket } from "./types.ts";
import { americanToDecimal, SPORTSBOOK_VIG } from "./sportsbook.ts";
import { normalCdf } from "./sportsbookOdds.ts";

// PARLAYS WITH MORE THAN ONE PICK FROM A GAME, the way a real book takes them:
//
//   - Picks from different games multiply. Picks from one game are linked (a
//     star's points over and his team covering come in together), so they're
//     priced as one: the chance they ALL come in, with the same hold a leg as
//     any parlay. Then the games multiply. A same game parlay and picks from
//     other games go on one ticket like that.
//   - The only picks refused are ones that can't all win (picksConflict).
//   - A leg that pushes or is voided (a man who didn't play) comes off, and
//     what's left is priced again as it stood when the bet was placed. The
//     links are kept on the bet for that (SportsbookBet.links).
//
// How strongly two picks move together is read off the game's own simulated
// games (worker/core/sportsbook/parlayLinks.ts), as a correlation. The chance
// of all of them is then the normal copula's: each leg keeps exactly the
// chance its own posted price gives it, whatever set that price, and only
// how they go together comes from the sims. It's steadier than counting how
// often all of them came in, which after four or five legs is a handful of
// simulated games.

// How each leg goes with each one before it: links[i][j], j < i. 0 for legs
// from different games.
export type ParlayLinks = number[][];

// --- The chance they all come in ------------------------------------------------

// The inverse of the normal curve (Acklam's, good to 1e-9 relative).
export const normalQuantile = (p: number): number => {
	if (p <= 0) {
		return Number.NEGATIVE_INFINITY;
	}
	if (p >= 1) {
		return Number.POSITIVE_INFINITY;
	}
	if (p > 0.5) {
		return -normalQuantile(1 - p);
	}
	if (p < 0.02425) {
		const q = Math.sqrt(-2 * Math.log(p));
		return (
			(((((-7.784894002430293e-3 * q - 3.223964580411365e-1) * q -
				2.400758277161838) *
				q -
				2.549732539343734) *
				q +
				4.374664141464968) *
				q +
				2.938163982698783) /
			((((7.784695709041462e-3 * q + 3.224671290700398e-1) * q +
				2.445134137142996) *
				q +
				3.754408661907416) *
				q +
				1)
		);
	}
	const q = p - 0.5;
	const r = q * q;
	return (
		((((((-3.969683028665376e1 * r + 2.209460984245205e2) * r -
			2.759285104469687e2) *
			r +
			1.38357751867269e2) *
			r -
			3.066479806614716e1) *
			r +
			2.506628277459239) *
			q) /
		(((((-5.447609879822406e1 * r + 1.615858368580409e2) * r -
			1.556989798598866e2) *
			r +
			6.680131188771972e1) *
			r -
			1.328068155288572e1) *
			r +
			1)
	);
};

// A lower triangle L with L L' = the correlations. A row that adds nothing of
// its own (the same number bet twice, a sum of ones already there) gets a 0 on
// the diagonal. undefined: no such numbers can go together that way.
export const factor = (
	n: number,
	r: (i: number, j: number) => number,
): number[][] | undefined => {
	const L: number[][] = [];
	for (let i = 0; i < n; i++) {
		const row: number[] = [];
		for (let j = 0; j < i; j++) {
			let sum = r(i, j);
			for (let k = 0; k < j; k++) {
				sum -= row[k]! * L[j]![k]!;
			}
			row.push(L[j]![j]! > 0 ? sum / L[j]![j]! : 0);
		}
		let own = 1;
		for (const x of row) {
			own -= x * x;
		}
		if (own < -0.01) {
			return undefined;
		}
		row.push(own < 1e-3 ? 0 : Math.sqrt(own));
		L.push(row);
	}
	return L;
};

const POINTS = 2000;
const PRIMES = [
	2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67, 71,
];

// The chance that legs with these chances all come in (Genz's method, on a
// fixed lattice: the same legs are always the same price).
export const chanceOfAll = (
	probs: number[],
	link: (i: number, j: number) => number,
): number => {
	const n = probs.length;
	// The least likely first: the rest are then mostly given.
	const order = probs.map((_, i) => i).sort((a, b) => probs[a]! - probs[b]!);
	const limits = order.map((i) => normalQuantile(probs[i]!));
	const L = factor(n, (i, j) => link(order[i]!, order[j]!));
	if (!L) {
		return probs.reduce((product, p) => product * p, 1);
	}
	const steps = order.map((_, i) => Math.sqrt(PRIMES[i % PRIMES.length]!) % 1);
	const y = Array<number>(n).fill(0);
	let total = 0;
	for (let point = 0; point < POINTS; point++) {
		let chance = 1;
		for (let i = 0; i < n; i++) {
			const row = L[i]!;
			let given = 0;
			for (let j = 0; j < i; j++) {
				given += row[j]! * y[j]!;
			}
			const own = row[i]!;
			if (own === 0) {
				y[i] = 0;
				if (given > limits[i]! + 1e-9) {
					chance = 0;
					break;
				}
				continue;
			}
			const here = normalCdf((limits[i]! - given) / own);
			chance *= here;
			if (chance < 1e-12) {
				chance = 0;
				break;
			}
			const u =
				((point + 0.5) / POINTS + point * (i === 0 ? 0 : steps[i]!)) % 1;
			y[i] = normalQuantile(Math.max(1e-12, u * here));
		}
		total += chance;
	}
	return total / POINTS;
};

// --- The price ----------------------------------------------------------------------

export type PricedLeg = { gid?: number; americanOdds: number };

// No game's picks pay more than this together: past it the chance is too small
// to be sure of.
export const SAME_GAME_MAX_DECIMAL = 2001;

// The legs of each game, and any other leg on its own, in the order they come.
export const parlayGroups = (legs: { gid?: number }[]): number[][] => {
	const groups: number[][] = [];
	const byGid = new Map<number, number[]>();
	for (const [i, { gid }] of legs.entries()) {
		const group = gid === undefined ? undefined : byGid.get(gid);
		if (group) {
			group.push(i);
			continue;
		}
		const fresh = [i];
		groups.push(fresh);
		if (gid !== undefined) {
			byGid.set(gid, fresh);
		}
	}
	return groups;
};

export const isSameGame = (legs: { gid?: number }[]) =>
	legs.length > 1 && parlayGroups(legs).length === 1;

export const parlayName = (legs: { gid?: number }[]) =>
	`${legs.length}-leg ${isSameGame(legs) ? "same game " : ""}parlay`;

const linkOf = (links: ParlayLinks | undefined, a: number, b: number) =>
	links?.[Math.max(a, b)]?.[Math.min(a, b)] ?? 0;

// What one game's legs pay together, a decimal multiplier.
export const groupDecimalOdds = (
	legs: PricedLeg[],
	group: number[],
	links: ParlayLinks | undefined,
): number => {
	const decimals = group.map((i) => americanToDecimal(legs[i]!.americanOdds));
	const link = (a: number, b: number) => linkOf(links, group[a]!, group[b]!);
	const linked = group.some((_, a) =>
		group.some((_, b) => b < a && link(a, b) !== 0),
	);
	if (!linked) {
		return decimals.reduce((product, d) => product * d, 1);
	}
	// (Its price without the hold.)
	const probs = decimals.map((d) =>
		Math.min(0.999, 1 / d / (1 + SPORTSBOOK_VIG)),
	);
	let held = chanceOfAll(probs, link);
	for (const [a, p] of probs.entries()) {
		// A leg that's in whenever another one is (a team to win, and the same
		// team +4.5) adds nothing, and is charged nothing.
		const given = probs.some(
			(q, b) => b !== a && link(a, b) > 0.9999 && (q < p || (q === p && b < a)),
		);
		if (!given) {
			held /= decimals[a]! * p;
		}
	}
	return Math.min(SAME_GAME_MAX_DECIMAL, Math.max(1.001, 1 / held));
};

// What a parlay pays, a decimal multiplier.
export const parlayDecimalOdds = (
	legs: PricedLeg[],
	links: ParlayLinks | undefined,
): number =>
	parlayGroups(legs).reduce(
		(product, group) => product * groupDecimalOdds(legs, group, links),
		1,
	);

// The links of the legs kept, for a ticket some of its legs came off.
export const linksOf = (
	links: ParlayLinks | undefined,
	kept: number[],
): ParlayLinks | undefined =>
	links && kept.map((a, i) => kept.slice(0, i).map((b) => linkOf(links, a, b)));

// --- Picks that can't all win ----------------------------------------------------

// Each pick is a line through the game's numbers (a team's points, a man's
// rebounds), and picks conflict when no box score is on the right side of all
// of them. Found out by elimination rather than by a list of pairs, so it's
// every way there is: over and under, both teams to win, a team by 6 and the
// other to win, six threes and under 14.5 points, team totals that don't add
// up to the game's.

// sum of coefficients x numbers >= min
type Line = { of: Record<string, number>; min: number };

const solvable = (lines: Line[]): boolean => {
	let left = lines;
	const names = new Set(lines.flatMap(({ of }) => Object.keys(of)));
	for (const name of names) {
		// (No number in a box score is below 0.)
		left = [...left, { of: { [name]: 1 }, min: 0 }];
	}
	for (const name of names) {
		const next: Line[] = [];
		const up: Line[] = [];
		const down: Line[] = [];
		for (const line of left) {
			const c = line.of[name] ?? 0;
			(c > 0 ? up : c < 0 ? down : next).push(line);
		}
		for (const a of up) {
			for (const b of down) {
				const ka = 1 / a.of[name]!;
				const kb = -1 / b.of[name]!;
				const of: Record<string, number> = {};
				for (const [line, k] of [
					[a, ka],
					[b, kb],
				] as const) {
					for (const [key, c] of Object.entries(line.of)) {
						if (key !== name) {
							of[key] = (of[key] ?? 0) + c * k;
						}
					}
				}
				next.push({ of, min: a.min * ka + b.min * kb });
			}
		}
		left = [];
		const seen = new Set<string>();
		for (const line of next) {
			const parts = Object.entries(line.of).filter(
				([, c]) => Math.abs(c) > 1e-9,
			);
			if (parts.length === 0) {
				if (line.min > 1e-6) {
					return false;
				}
				continue;
			}
			const of = Object.fromEntries(parts.sort(([a], [b]) => (a < b ? -1 : 1)));
			const key = JSON.stringify([of, line.min]);
			if (!seen.has(key)) {
				seen.add(key);
				left.push({ of, min: line.min });
			}
		}
	}
	return true;
};

const negated = (of: Record<string, number>) =>
	Object.fromEntries(Object.entries(of).map(([key, c]) => [key, -c]));

// On the winning side of a number (a push isn't).
const beats = (
	of: Record<string, number>,
	side: "over" | "under",
	line: number,
): Line =>
	side === "over"
		? { of, min: Math.floor(line) + 1 }
		: { of: negated(of), min: 1 - Math.ceil(line) };

const COMBOS: Record<string, string[]> = {
	pra: ["pts", "trb", "ast"],
	pr: ["pts", "trb"],
	pa: ["pts", "ast"],
};

const DOUBLES = ["pts", "trb", "ast", "stl", "blk"];

const choose = (from: string[], n: number): string[][] =>
	n === 0
		? [[]]
		: from.flatMap((first, i) =>
				choose(from.slice(i + 1), n - 1).map((rest) => [first, ...rest]),
			);

const conflictInGame = (markets: SportsbookMarket[]): boolean => {
	const tids = new Set<number | string>();
	for (const m of markets) {
		if ("homeTid" in m && m.homeTid !== undefined) {
			tids.add(m.homeTid);
		}
		if ("awayTid" in m && m.awayTid !== undefined) {
			tids.add(m.awayTid);
		}
		if (m.type === "gameMoneyline" || m.type === "gameSpread") {
			tids.add(m.pickTid);
		} else if (m.type === "teamGameProp") {
			tids.add(m.tid);
		}
	}
	const [first = "a", second = "b"] = tids;
	const pts = (tid: number | string) => `${tid}:pts`;
	const by = (tid: number) => ({
		[pts(tid)]: 1,
		[pts(tid === first ? second : first)]: -1,
	});

	const game: Line[] = [];
	const players = new Map<number, { lines: Line[]; doubles: number }>();
	const playerOf = (pid: number) => {
		let entry = players.get(pid);
		if (!entry) {
			// (A three is 3 points.)
			entry = { lines: [{ of: { pts: 1, tp: -3 }, min: 0 }], doubles: 0 };
			players.set(pid, entry);
		}
		return entry;
	};
	for (const m of markets) {
		if (m.type === "gameMoneyline") {
			game.push({ of: by(m.pickTid), min: 1 });
		} else if (m.type === "gameSpread") {
			game.push(beats(by(m.pickTid), "over", 0 - m.line));
		} else if (m.type === "gameTotal") {
			game.push(beats({ [pts(first)]: 1, [pts(second)]: 1 }, m.side, m.line));
		} else if (m.type === "teamGameProp") {
			game.push(beats({ [`${m.tid}:${m.stat}`]: 1 }, m.side, m.line));
		} else if (m.type === "playerProp") {
			const of = Object.fromEntries(
				(COMBOS[m.stat] ?? [m.stat]).map((stat) => [stat, 1]),
			);
			playerOf(m.pid).lines.push(beats(of, m.side, m.line));
		} else if (m.type === "playerMilestone") {
			const entry = playerOf(m.pid);
			entry.doubles = Math.max(entry.doubles, m.milestone === "dd" ? 2 : 3);
		}
	}
	return (
		!solvable(game) ||
		[...players.values()].some(
			({ doubles, lines }) =>
				!choose(DOUBLES, doubles).some((stats) =>
					solvable([
						...lines,
						...stats.map((stat) => ({ of: { [stat]: 1 }, min: 10 })),
					]),
				),
		)
	);
};

// The fewest picks among these that can't all win, or undefined.
export const picksConflict = (
	markets: SportsbookMarket[],
): number[] | undefined => {
	const legs = markets.map((market) => ({
		gid: "gid" in market ? market.gid : undefined,
	}));
	for (const group of parlayGroups(legs)) {
		const of = (indexes: number[]) => indexes.map((i) => markets[i]!);
		if (group.length < 2 || !conflictInGame(of(group))) {
			continue;
		}
		let fewest = group;
		for (const i of group) {
			const without = fewest.filter((j) => j !== i);
			if (conflictInGame(of(without))) {
				fewest = without;
			}
		}
		return fewest;
	}
	return undefined;
};
