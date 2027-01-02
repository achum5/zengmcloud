import { realGauss, uniform } from "../../../common/random.ts";
import { amongFive, type Rating } from "./amongFive.ts";

// WHAT HAPPENS TO THE BALL (the realistic engine, realistic.ts): how it is lost,
// when and where on the floor, who the pass was meant for - and who throws it in
// and to whom after a whistle or a basket. That it is lost, and by whom, is the
// players' ratings' to say (GameSim's probTov, probStl and "turnovers").
//
// Fit to the NBA's: kinds and times to its play-by-play of 2023-24 (1,230 games,
// 33,000 turnovers), places and throw-ins to 98 games its cameras tracked in
// 2015-16 (2,154 turnovers, 6,449 throw-ins). Tools and numbers:
// /mnt/project-files/threads/sim-engine.

export type TurnoverKind =
	| "badPass"
	| "lostBall"
	| "travel"
	| "charge"
	| "screen"
	| "stepOut"
	| "backcourt"
	| "threeSeconds"
	| "doubleDribble"
	| "shotClock"
	| "fiveSeconds";

// [feet from the baseline of the basket his team goes at, across from the left
// sideline], as shots have it (common/shotSpots.ts)
export type Spot = [depth: number, across: number];

export const COURT = 94;
const HALF = COURT / 2;
const MIDDLE = 25;

// The ratings it goes by
export type Man = {
	compositeRating: {
		blocking: number;
		dribbling: number;
		passing: number;
		shootingAtRim: number;
		shootingThreePointer: number;
		usage: number;
	};
};

const mean = (
	men: readonly Man[],
	rating: keyof Man["compositeRating"],
): number => {
	let sum = 0;
	for (const p of men) {
		sum += p.compositeRating[rating];
	}
	return sum / men.length;
};

const pick = <T>(
	list: readonly T[],
	weight: (x: T) => number,
	random = Math.random,
): T => {
	const weights = list.map(weight);
	let r = random() * weights.reduce((sum, x) => sum + x, 0);
	for (const [i, x] of weights.entries()) {
		r -= x;
		if (r < 0) {
			return list[i]!;
		}
	}
	return list.at(-1)!;
};

// HOW, given whose it was: how often for a man like the rest of the five he is
// with, and what being bigger (shot blocking stands for it) or the better passer
// does to that, on its log. The NBA's big men set the screens and stand in the
// lane, its passers throw it away.
type Tilt = { often: number; size: number; passer: number };

// ... taken from him: a pass picked off, or the ball out of his hands
const PICKED_OFF: Tilt = { often: 1.6, size: -3, passer: 1.3 };

// ... or not. `foul`: a whistle on him, so as often as fouls are called.
type Dead = { kind: TurnoverKind; out?: true; foul?: true } & Tilt;
const DEAD: Dead[] = [
	{ kind: "badPass", out: true, often: 0.25, size: -1.9, passer: 3 },
	{ kind: "lostBall", out: true, often: 0.136, size: -0.9, passer: 0.7 },
	{ kind: "charge", foul: true, often: 0.025, size: 1.7, passer: -2 },
	{ kind: "screen", foul: true, often: 0.215, size: 6.7, passer: -2 },
	{ kind: "travel", often: 0.132, size: -0.5, passer: -0.4 },
	{ kind: "stepOut", often: 0.061, size: -2.9, passer: -1.7 },
	{ kind: "backcourt", often: 0.014, size: -2.8, passer: 1.7 },
	{ kind: "threeSeconds", often: 0.0095, size: 7.1, passer: -3.5 },
	{ kind: "doubleDribble", often: 0.0125, size: -2.4, passer: 2.2 },
	{ kind: "shotClock", often: 0.064, size: 0, passer: 0 },
];

// WHEN, next to the rest of them: the big man's screen comes early, three seconds
// take a while ...
const WHEN: Partial<Record<TurnoverKind, number>> = {
	charge: 0.83,
	screen: 0.83,
	stepOut: 0.83,
	threeSeconds: 1.2,
	doubleDribble: 0.6,
};
const WHEN_OUT = 0.85;
// ... and nothing of the kind can happen sooner than this [seconds]
const SOONEST: Partial<Record<TurnoverKind, number>> = {
	backcourt: 4,
	charge: 1,
	screen: 1,
	threeSeconds: 6,
	doubleDribble: 1,
};

export type Loss = {
	kind: TurnoverKind;
	// The ball itself went out of bounds
	out: boolean;
	// Next to how far into the trip others are, and at the soonest [seconds]
	when: number;
	soonest: number;
};

const loss = (kind: TurnoverKind, out = false): Loss => ({
	kind,
	out,
	when: out ? WHEN_OUT : (WHEN[kind] ?? 1),
	soonest: SOONEST[kind] ?? 0,
});

// Nobody is set up to screen for anybody this soon: a foul of his on the way up
// the floor is a charge.
const SCREENS_FROM = 4; // [seconds]
export const soonKind = (kind: TurnoverKind, seconds: number): TurnoverKind =>
	kind === "screen" && seconds < SCREENS_FROM ? "charge" : kind;

export const howLost = ({
	p,
	five,
	stolen,
	latest,
	runsOut,
	fouls,
}: {
	p: Man;
	five: readonly Man[];
	stolen: boolean;
	// There is this long to lose it in [seconds] ...
	latest: number;
	// ... and that gets to the end of the shot clock
	runsOut: boolean;
	// How tightly it is called: 1 is today's NBA
	fouls: number;
}): Loss => {
	const size = p.compositeRating.blocking - mean(five, "blocking");
	const passer = p.compositeRating.passing - mean(five, "passing");
	const odds = (tilt: Tilt) =>
		tilt.often * Math.exp(tilt.size * size + tilt.passer * passer);
	const mates = five.length > 1;

	if (stolen) {
		const pass = mates ? odds(PICKED_OFF) : 0;
		return loss(Math.random() * (1 + pass) < pass ? "badPass" : "lostBall");
	}

	const { kind, out } = pick(DEAD, (dead) =>
		(!mates && (dead.kind === "badPass" || dead.kind === "screen")) ||
		(dead.kind === "shotClock" && !runsOut) ||
		(SOONEST[dead.kind] ?? 0) > latest
			? 0
			: odds(dead) * (dead.foul ? fouls : 1),
	);
	return loss(kind, out);
};

// A PASS IS MEANT FOR any of the others, a little sooner for who finishes.
const FINISHER = 1.3;
export const meantFor = <T extends Man>(p: T, five: readonly T[]): T =>
	pick(five, (p2) =>
		p2 === p ? 0 : Math.exp(FINISHER * p2.compositeRating.shootingAtRim),
	);

// WHERE THE BALL STARTS FROM on a trip [feet from the baseline it is going to]
export const STARTS_AT = {
	ownBasket: 82, // caught after a basket, or out of bounds under there
	board: 86,
	tip: 60,
	ownBoard: 6,
	side: 28, // in the front court, after a whistle
};

// What was `depth` feet from the baseline one team goes at, for the other
export const otherWay = (depth: number) => COURT - depth;
export const upFront = (depth: number) => depth < HALF;

// WHERE HE LOSES IT. Once the team is set, all over its half of the floor, a
// little nearer the basket the later it gets; before that on the way up, and some
// get there much sooner than others.
const SET = { depth: 17, spread: 9, creeps: 0.35, from: 9, nearest: 12 };
const WIDE = 11.5;
const WAY_UP = { from: 1, slowest: 4, fastest: 24, power: 1.2 };
const NEARER: Partial<Record<TurnoverKind, number>> = {
	badPass: 1.1,
	lostBall: 0.9,
	charge: 0.7,
	screen: 0.9,
	travel: 0.9,
};

const inside = (x: number, low: number, high: number) =>
	Math.max(low, Math.min(high, x));

export const whereLost = (
	kind: TurnoverKind,
	seconds: number,
	startsAt: number,
): Spot => {
	if (kind === "threeSeconds") {
		return [uniform(4, 13), MIDDLE + uniform(-7, 7)];
	}
	const across =
		kind === "stepOut"
			? MIDDLE + (Math.random() < 0.5 ? -1 : 1) * uniform(23, 24.8)
			: inside(MIDDLE + realGauss(0, WIDE), 1.5, 48.5);
	if (kind === "backcourt") {
		return [uniform(HALF + 0.5, HALF + 9), across];
	}
	if (kind === "fiveSeconds") {
		return [startsAt, across < MIDDLE ? 0 : 50];
	}
	if (startsAt === STARTS_AT.ownBoard && seconds < 2) {
		return [uniform(2, 11), inside(MIDDLE + realGauss(0, 5), 10, 40)];
	}

	const set =
		Math.max(
			SET.nearest,
			SET.depth - SET.creeps * Math.max(0, seconds - SET.from),
		) * (NEARER[kind] ?? 1);
	const wayUp =
		startsAt -
		uniform(WAY_UP.slowest, WAY_UP.fastest) *
			Math.max(0, seconds - WAY_UP.from) ** WAY_UP.power;
	return [
		inside(
			Math.max(Math.abs(realGauss(set, SET.spread)), wayUp),
			1.5,
			COURT - 1.5,
		),
		across,
	];
};

// THE THROW-IN. Who takes it and who gets it, by what each is next to the others
// on the floor (per point of his rating, on the odds): after a basket a big man
// takes it out of the net and gives it to who brings it up; at the side up front
// it is a passer's or a shooter's to throw.
export type ThrowInFrom = "basket" | "ownEnd" | "front";
type Part = { [key in keyof Man["compositeRating"]]?: number };
const THROWS: Record<ThrowInFrom, Part> = {
	basket: {
		dribbling: -8.1,
		passing: 4.7,
		blocking: 8.9,
		usage: -4.5,
		shootingThreePointer: 1.5,
	},
	ownEnd: {
		dribbling: -7,
		passing: 4.2,
		blocking: 9.1,
		usage: -6.6,
		shootingThreePointer: 2.5,
	},
	front: {
		dribbling: 4.6,
		passing: -2.5,
		blocking: -3.3,
		usage: 0.6,
		shootingThreePointer: 2,
	},
};
// (who gets it, by what he is among the five: amongFive.ts)
const CATCHES: Record<ThrowInFrom, Part> = {
	basket: {
		dribbling: 3.2,
		passing: 11.8,
		blocking: -8.4,
		usage: -7.4,
		shootingThreePointer: -1,
	},
	ownEnd: {
		dribbling: 4.3,
		passing: 7.5,
		blocking: -8.5,
		usage: -5.2,
		shootingThreePointer: -1.5,
	},
	front: {
		dribbling: -0.1,
		passing: 5.8,
		blocking: -2.5,
		usage: -3.3,
		shootingThreePointer: -1.5,
	},
};

export const thrower = <T extends Man>(
	from: ThrowInFrom,
	five: readonly T[],
	catches?: T,
	random?: () => number,
): T =>
	pick(
		five,
		(p) => {
			if (p === catches) {
				return 0;
			}
			let x = 0;
			for (const [rating, per] of Object.entries(THROWS[from])) {
				x += per * p.compositeRating[rating as keyof Part];
			}
			return Math.exp(x);
		},
		random,
	);

// How likely each of them is to get it
export const mayCatch = (
	from: ThrowInFrom,
	five: readonly Man[],
	throws: Man | undefined,
): number[] => {
	const x = five.map(() => 0);
	for (const [rating, per] of Object.entries(CATCHES[from])) {
		const his = amongFive(five, rating as Rating & keyof Part);
		for (const i of x.keys()) {
			x[i]! += per * his[i]!;
		}
	}
	return five.map((p, i) => (p === throws ? 0 : Math.exp(x[i]!)));
};

export const catcher = <T extends Man>(
	from: ThrowInFrom,
	five: readonly T[],
	throws: T,
	random?: () => number,
): T => {
	const odds = mayCatch(from, five, throws);
	return pick(five, (p) => odds[five.indexOf(p)]!, random);
};

// Of the turnovers on trips that begin with one, these were the throw-in itself:
// picked off, out of bounds or never thrown.
export const LOST_ON_THROW_IN: Record<ThrowInFrom, number> = {
	basket: 0.025,
	ownEnd: 0.035,
	front: 0.06,
};
// ... held for five seconds, of those not stolen: with a play on for it, up front.
const NEVER_THROWN = 0.6;
export const throwInLost = (from: ThrowInFrom, stolen: boolean) =>
	from === "front" && !stolen && Math.random() < NEVER_THROWN
		? loss("fiveSeconds")
		: loss("badPass", !stolen);
