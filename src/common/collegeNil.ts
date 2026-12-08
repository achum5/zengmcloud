import { helpers } from "./helpers.ts";

// COLLEGE NIL MONEY AS IT IS IN REAL LIFE (rebuilt 2026-12-08, Alex: "the
// team NIL numbers are not even close"). Every amount is thousands of
// dollars a season at the default salary cap ($150M); the league's own cap
// scales it all (collegeMoneyScale), as BBGM scales its money, so a league
// whose cap grows with inflation pays NIL that grows with it and nothing
// drifts over decades.
//
// What real 2026-27 men's basketball rosters cost (revenue share + NIL):
// - CBS Sports, 80 high-majors: $13.5M average, 11 programs over $20M
//   (Kentucky, Duke, Florida, Louisville, Michigan, UNC, ...), the SEC $17.3M,
//   the ACC $11.9M; the NIL Standard has Kentucky at $26M, Momcilovic $6M,
//   Diallo $4M, then $2.2M, $1.4M, $1.4M, about $0.5-1M for the rest of the
//   rotation and a little over $0.1M at the end of the bench.
// - RosterIndex, all 365: #1 $22.9M, #10 $19.3M, #25 $15.6M, #50 $11.8M,
//   #75 $7.2M, #100 $2.8M, #150 $1.9M, #200 $1.5M, #250 $1.2M, #300 $1.0M,
//   last $0.4M. Opendorse: other mid-majors $2-5M, low-majors $1-2M.
// - The best paid: Momcilovic and Bidunga about $6M, six players at $5M+,
//   the best bigs near $5M and guards/wings near $4M; top freshmen $2-4M.
//
// A player's price is his value (by how good he is among college players,
// or a recruit by his class rank) times how much money his school has: a
// program's NIL money climbs steeply from the mid-majors (about 0.6 of a
// player's value) to the power-conference level (about 1.7), where
// collectives and revenue sharing pay a role player what a mid-major pays
// its star.

// The salary cap that the amounts are at.
export const NIL_REFERENCE_CAP = 150000;

export const collegeMoneyScale = (salaryCap: number) =>
	salaryCap > 0 ? salaryCap / NIL_REFERENCE_CAP : 1;

// Log-linear between points.
const logInterp = (points: [number, number][], x: number) => {
	if (x <= points[0]![0]) {
		return points[0]![1];
	}
	for (let i = 1; i < points.length; i++) {
		const [x1, y1] = points[i]!;
		if (x <= x1) {
			const [x0, y0] = points[i - 1]!;
			const t = (x - x0) / (x1 - x0);
			return Math.exp(Math.log(y0) + t * (Math.log(y1) - Math.log(y0)));
		}
	}
	return points.at(-1)![1];
};

// A college player's value (his ask), by where he ranks among all college
// players (0 = the best, 1 = the worst), fitted with nilPayShare so rosters
// and the best paid come out as above.
const VALUE_BY_PCT: [number, number][] = [
	[0, 3700],
	[0.003, 2800],
	[0.01, 1950],
	[0.025, 1250],
	[0.05, 980],
	[0.1, 740],
	[0.2, 370],
	[0.35, 195],
	[0.5, 155],
	[0.75, 115],
	[1, 35],
];
export const nilValueForPct = (pct: number) =>
	logInterp(VALUE_BY_PCT, helpers.bound(pct, 0, 1));

// A high school recruit's ask, by his rank in his class (rank / class
// size): the number one recruit at a blue blood about $4M, the last
// five-star about $1M, a top-100 kid $0.5M, a three-star at a mid-major
// under $0.1M.
const VALUE_BY_CLASS_RANK: [number, number][] = [
	[0, 2700],
	[0.0034, 1600],
	[0.0068, 1150],
	[0.0205, 650],
	[0.068, 350],
	[0.205, 170],
	[0.41, 115],
	[0.68, 75],
	[0.89, 45],
	[1, 25],
];
export const recruitNilValue = (rank: number, classSize: number) =>
	logInterp(
		VALUE_BY_CLASS_RANK,
		helpers.bound((rank - 1) / Math.max(1, classSize), 0, 1),
	);

// How much of a player's value a program of this prestige pays: about 0.6
// below the power-conference level, about 1.7 at the top, the climb
// between prestige 45 and 70.
export const NIL_PAY_SHARE_LOW = 0.58;
export const NIL_PAY_SHARE_HIGH = 1.7;
const PAY_SHARE_MID = 56;
const PAY_SHARE_WIDTH = 5;
export const nilPayShare = (prestige: number) =>
	NIL_PAY_SHARE_LOW +
	(NIL_PAY_SHARE_HIGH - NIL_PAY_SHARE_LOW) /
		(1 + Math.exp(-(prestige - PAY_SHARE_MID) / PAY_SHARE_WIDTH));

// What a program of this prestige pays a player of this value (his ask).
export const nilPaidAt = (ask: number, prestige: number) =>
	Math.round((ask * nilPayShare(prestige)) / 5) * 5;

// A program's yearly NIL budget before its athletic director moves it:
// about a quarter over what a program its size pays its roster, room for
// a coach to outbid the computer schools its size (about $24M at the top,
// $8.5M at prestige 60, $1.8M at 30, about $1.1M at the bottom).
export const nilBudgetBase = (prestige: number) =>
	Math.round(
		(1.25 * nilPayShare(prestige) * (1500 + 1.1 * Math.max(0, prestige) ** 2)) /
			10,
	) * 10;
