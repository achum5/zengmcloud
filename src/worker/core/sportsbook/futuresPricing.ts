// HOW THE TEAM FUTURES BOARDS ARE PRICED (title, conference, division, and
// the college book's title, Final Four, conference tournament and regular
// season boards).
//
// The chances come in exact (common/sportsbookFutures.ts works every bracket
// out instead of counting simulated titles), so every team on a board has its
// own number however small, already in order, already adding up to one
// winner. What is left is what a real book does to them, and it is one thing:
// the hold.
//
// ONE HOLD MODEL FOR EVERY BOARD. Each board is held to a total - its
// overround, what its implied chances add up to - set from real books' boards
// (futuresOverround), and the hold is spread over the board the standard way
// books carry the favourite-longshot bias: each price is the true chance
// raised to one power, the power solved so the board adds up to its total
// (the "power method"). A favourite carries a couple of points, a longshot
// several times its own chance. Then each price goes on the ladder of round
// numbers books post (+5000, never +5070), rounded toward the book, out to a
// top rung of +200000 - DraftKings' own longest title price.

// THE BOARD TOTALS. Measured off real boards (DraftKings unless noted):
//   - a two-team board, the finals: a series price, the game lines' 4.5%;
//   - four teams, the 2025 conference finals: OKC -185, NYK +490, MIN +600,
//     IND +800 - 107%;
//   - five-team divisions before the 2025-26 season: Atlantic 107%, Central,
//     Southeast and Southwest (FanDuel) 106-107%;
//   - twenty teams at the play-in: 111% (April 2026), 113% (April 2025);
//   - the 68-team NCAA tournament field, March 2026: 131%;
//   - a thirty-team title board before the season: about 125%.
// Fitted (least squares, all seven within 1.5 points): each team a book
// prices adds about 0.38 points, a little more for the first few, and
// before the season is played about 0.3 more each for the months still to
// go. A team whose chance is shorter than the top rung itself (see
// FUTURES_TOP_PRICE) is not priced at all - it goes up at the top rung, as
// the field does on a real board - so it adds nothing to the total.
const HOLD_TWO_WAY = 0.045;
const HOLD_PER_LOG_TEAM = 0.0035;
const HOLD_PER_TEAM = 0.0038;
const HOLD_PER_TEAM_SEASON = 0.003;

// `teams`: how many a board prices, per winner it pays (a Final Four board
// pays four); `seasonLeft`: how much of the regular season is still to play
// (1 before it, 0 from the playoffs on).
export const futuresOverround = (teams: number, seasonLeft: number) =>
	1 +
	HOLD_TWO_WAY +
	HOLD_PER_LOG_TEAM * Math.log(Math.max(2, teams) / 2) +
	HOLD_PER_TEAM * Math.max(0, teams - 2) +
	HOLD_PER_TEAM_SEASON *
		Math.max(0, teams - 1) *
		Math.min(1, Math.max(0, seasonLeft));

// The held chances of one board: each true chance raised to the power that
// makes the board add up to `overround` times what its chances add up to -
// one winner on a title board, four on a Final Four board (k below 1 lifts
// every price, the longshots most).
export const holdBoard = (
	probs: Map<number, number>,
	overround: number,
): Map<number, number> => {
	const out = new Map<number, number>([...probs].map(([tid]) => [tid, 0]));
	const ps = [...probs]
		.filter(([, p]) => p > 0)
		.map(([tid, p]) => [tid, Math.min(1, p)] as const);
	const total = ps.reduce((s, [, p]) => s + p, 0);
	if (total <= 0) {
		return out;
	}
	const target = overround * total;
	const sumAt = (k: number) => ps.reduce((s, [, p]) => s + p ** k, 0);
	// (No board needs a power below 0.3: that is a 1% shot held at 25%.)
	let k = 1;
	if (overround > 1 && sumAt(1) < target) {
		let lo = 0.3;
		let hi = 1;
		if (sumAt(lo) <= target) {
			k = lo;
		} else {
			for (let i = 0; i < 60; i++) {
				const mid = (lo + hi) / 2;
				if (sumAt(mid) > target) {
					lo = mid;
				} else {
					hi = mid;
				}
			}
			k = (lo + hi) / 2;
		}
	}
	for (const [tid, p] of ps) {
		out.set(tid, p ** k);
	}
	return out;
};

// The price ladder: the numbers a book posts. Steps widen as prices lengthen.
const LADDER_STEPS: [number, number][] = [
	[200, 5],
	[300, 10],
	[500, 25],
	[1000, 50],
	[2000, 100],
	[5000, 250],
	[10_000, 500],
	[20_000, 1000],
	[50_000, 2500],
	[100_000, 5000],
	[200_000, 10_000],
];
export const FUTURES_TOP_PRICE = 200_000;
export const FUTURES_LADDER: number[] = (() => {
	const out: number[] = [];
	let x = 100;
	for (const [upTo, step] of LADDER_STEPS) {
		while (x < upTo) {
			out.push(x);
			x += step;
		}
	}
	out.push(FUTURES_TOP_PRICE);
	return out;
})();

// The rung at or below `x` (longshots: round toward the shorter price).
const rungAtOrBelow = (x: number) => {
	if (x < FUTURES_LADDER[0]!) {
		return FUTURES_LADDER[0]!;
	}
	let lo = 0;
	let hi = FUTURES_LADDER.length - 1;
	while (lo < hi) {
		const mid = Math.ceil((lo + hi) / 2);
		if (FUTURES_LADDER[mid]! <= x) {
			lo = mid;
		} else {
			hi = mid - 1;
		}
	}
	return FUTURES_LADDER[lo]!;
};

// The rung at or above `x` (favourites: round toward the bigger lay).
const rungAtOrAbove = (x: number) => {
	for (const rung of FUTURES_LADDER) {
		if (rung >= x) {
			return rung;
		}
	}
	return Math.ceil(x / 1000) * 1000;
};

// A held chance as a posted price: on the ladder, rounded toward the book,
// no longer than the top rung. Nothing (a team that can't win from here in
// any world the book drew) goes up at the top rung.
export const priceHeld = (held: number) => {
	if (held <= 0) {
		return FUTURES_TOP_PRICE;
	}
	if (held >= 1) {
		return -100_000;
	}
	if (held >= 0.5) {
		return -rungAtOrAbove((100 * held) / (1 - held));
	}
	return Math.min(FUTURES_TOP_PRICE, rungAtOrBelow((100 * (1 - held)) / held));
};

// The true chance the top rung stands for: below it, the book has no price.
const TOP_RUNG_CHANCE = 100 / (100 + FUTURES_TOP_PRICE);

// A whole board's prices: tid -> American odds. Only the teams with a real
// chance are priced and held; the rest go up at the top rung. The board's
// winners are what its chances add up to (one for a title, four for a Final
// Four).
export const priceBoard = (
	probs: Map<number, number>,
	seasonLeft: number,
): Map<number, number> => {
	const total = [...probs.values()].reduce((s, p) => s + p, 0);
	const winners = Math.max(1, Math.round(total));
	const priced = new Map([...probs].filter(([, p]) => p >= TOP_RUNG_CHANCE));
	const held = holdBoard(
		priced,
		futuresOverround(priced.size / winners, seasonLeft),
	);
	return new Map(
		[...probs].map(([tid]) => [
			tid,
			held.has(tid) ? priceHeld(held.get(tid)!) : FUTURES_TOP_PRICE,
		]),
	);
};
