import { sizeOf } from "../../../common/whoGuards.ts";

// WHO GUARDS WHOM (the realistic engine, realistic.ts). A team sorts out before
// a trip begins who has whom: men of a size and a kind, big on big and ball
// handler on ball handler, mostly the same for as long as these ten are out
// there. Getting back to it takes a dead ball or a walk up the floor. Off a board
// or a steal whoever is there takes whoever comes, and once they are set a screen
// now and then has two of them trade. So every shot, foul and loss has a man on
// it, and his say in it: most of the blocks on a jumper are his, half of those at
// the rim, six fouls in ten. How many of any of it there are, and who is good at
// it, are the players' ratings' to say, as before.
//
// Fit to the NBA's: 631 games its cameras tracked in 2015-16, 11,000 stretches of
// the same ten men (tools and numbers: /mnt/project-files/threads/sim-engine,
// step6).

export type Guard = {
	id: number;
	pos: string;
	compositeRating: {
		blocking: number;
		defenseInterior: number;
		defensePerimeter: number;
		dribbling: number;
		jumpBall: number;
		rebounding: number;
	};
};

// (How big a man plays: one of this and up is a big man.)
const BIG = 1.25;

// Who suits whom (log odds of one way for five to take five over another): what
// each of these being that far apart costs - size in positions, how high he gets
// (height most of it), rebounding, dribbling - and the better defender on the
// better ball handler, a little.
const APART = {
	size: -1.59,
	jumpBall: -7.4,
	rebounding: -5.05,
	dribbling: -3.2,
};
const STOPPER = 5.7;
// The rest of it no rating says: an NBA coach's pairs are the best ones by all
// that six times in ten. Up to this much one way or the other, for the night.
const TASTE = 1.6;
// What they have they keep, unless it is worth this much to change
const SETTLED = 0.3;

// HOW OFTEN TWO OF THEM HAVE EACH OTHER'S MAN as a trip begins, by how the ball
// was won; and two more.
export type Won = "basket" | "board" | "steal" | "dead";
const CROSSED: Record<Won, number> = {
	basket: 0.15,
	board: 0.33,
	steal: 0.33,
	dead: 0.03,
};
const CROSSED_AGAIN = 0.3;
// (Which two: as above, but it matters this much as much.)
const ANYBODY = 0.22;

// ON THE SHOT somebody else may be there: before they are back, whoever is; and
// then a trade, every second of it [odds a second]. With his own man back on him,
// for one, or a big man, or whoever had the man that passed it to him.
const NOT_BACK = 0.5;
const TRADES = 0.017;
// ... how many seconds before it, if they weren't crossed up from the first
export const tradedAgo = (
	early: number,
	seconds: number,
	random: () => number,
): number | undefined =>
	random() * (NOT_BACK * early + TRADES * seconds) < TRADES * seconds
		? random() * seconds
		: undefined;
const TO = { hisOwn: 0.95, big: 0.53, passers: 0.63 };

const pickOne = (weights: readonly number[]) => {
	let sum = 0;
	for (const weight of weights) {
		sum += weight;
	}
	let r = Math.random() * sum;
	for (const [i, weight] of weights.entries()) {
		r -= weight;
		if (r < 0) {
			return i;
		}
	}
	return weights.length - 1;
};

const swap = (list: number[], i: number, j: number) => {
	const was = list[i]!;
	list[i] = list[j]!;
	list[j] = was;
};

// HIS SAY IN IT, next to any of the other four as good at it: how many times as
// often it is he who does it (`his`), and how much being good at it counts for
// (pickPlayer's power).
type Say = { his: number; power: number };
export type Kind =
	| "atRim"
	| "lowPost"
	| "midRange"
	| "threePointer"
	| "putBack"
	| "tipIn";

// ... who blocks it, and whether it is blocked at all: of two shots from the same
// place the one with the shot blocker on it is this much likelier to be (`more`, of
// his part of the five's shot blocking; the NBA's goes up with it to the .48 at the
// rim, .32 from in between and 1.5 on a three).
const AT_THE_RIM = { his: 3.5, power: 8, more: Math.sqrt };
const UNDER_IT = { his: 2.7, power: 5, more: Math.sqrt };
export const BLOCKS: Record<Kind, Say & { more: (x: number) => number }> = {
	atRim: AT_THE_RIM,
	lowPost: { his: 5, power: 8, more: Math.sqrt },
	midRange: { his: 12, power: 4.3, more: Math.cbrt },
	threePointer: { his: 21, power: 3, more: (x) => x * Math.sqrt(x) },
	putBack: UNDER_IT,
	tipIn: UNDER_IT,
};

// ... who fouls him, on a shot or away from one
export const FOULS = {
	shot: { his: 6.7, power: 1.17 },
	other: { his: 11.5, power: 1 },
	looseBall: { his: 8 },
};

// ... who takes it from him: out of his hands, or his pass - off the man it is
// meant for more often than off himself.
export const STEALS = {
	lostBall: { his: 3.9, power: 4.8 },
	badPass: { his: 1.15, catchers: 2.65, power: 4.3 },
};

// HOW HARD HE MAKES IT. Next to the rest of the five (the whole defense's say in
// it is as before), what each point of his rating takes off the shot - at the
// rim nearly all of it is in being big and long, on a jumper in keeping up, and
// there not much. A man his size usually has one of a size on him, so next to
// that (`size`: per point of the shooter's own height over his mates').
type Contest = {
	rating: "defenseInterior" | "defensePerimeter";
	takes: number;
	size: number;
};
const CONTESTS: Partial<Record<Kind, Contest>> = {
	atRim: { rating: "defenseInterior", takes: 0.42, size: 0.35 },
	lowPost: { rating: "defenseInterior", takes: 0.15, size: 0.35 },
	midRange: { rating: "defensePerimeter", takes: 0.11, size: -0.07 },
	threePointer: { rating: "defensePerimeter", takes: 0.04, size: -0.07 },
};

// A team on defense. Everything by their places on the floor, both fives': whose
// place he takes he takes over from.
export class Matchups<T extends Guard> {
	private readonly suits = new Map<T, Map<T, number>>();
	private ours: T[] = [];
	private theirs: T[] = [];
	// How each of ours suits each of theirs
	private suit: number[][] = [];
	// For each of the men with the ball, which of ours has him: as planned, and
	// right now
	private plan: number[] = [];
	now: number[] = [];
	// The five of them, on average
	private usual = { defenseInterior: 0, defensePerimeter: 0, jumpBall: 0 };
	private blocks: Partial<Record<Kind, number[]>> = {};
	// How good each man is at blocking a shot, as far as it counts
	private readonly blockers = new Map<T, Partial<Record<Kind, number>>>();
	// (What his rating is off by: see GameSim's college.)
	private readonly shift: number;

	constructor(shift = 0) {
		this.shift = shift;
	}

	private howTheySuit(p: T, on: T) {
		let his = this.suits.get(p);
		if (!his) {
			his = new Map();
			this.suits.set(p, his);
		}
		let suit = his.get(on);
		if (suit === undefined) {
			const a = p.compositeRating;
			const b = on.compositeRating;
			suit =
				APART.size * Math.abs(sizeOf(p.pos) - sizeOf(on.pos)) +
				APART.jumpBall * Math.abs(a.jumpBall - b.jumpBall) +
				APART.rebounding * Math.abs(a.rebounding - b.rebounding) +
				APART.dribbling * Math.abs(a.dribbling - b.dribbling) +
				STOPPER * a.defensePerimeter * b.dribbling +
				TASTE * (Math.random() - Math.random());
			his.set(on, suit);
		}
		return suit;
	}

	// What it is worth for the men on these two to trade
	private trade(has: readonly number[], i: number, j: number) {
		const a = this.suit[has[i]!]!;
		const b = this.suit[has[j]!]!;
		return a[j]! + b[i]! - a[i]! - b[j]!;
	}

	// Somebody has come in, on either side: any two trade that are the better for it
	private sortOut(ours: readonly T[], theirs: readonly T[]) {
		const n = ours.length;
		const first = this.plan.length !== n;
		if (first) {
			this.plan = ours.map((_, i) => i);
			this.suit = ours.map(() => []);
		}
		let sameFive = !first;
		for (let i = 0; i < n; i++) {
			const p = ours[i]!;
			sameFive &&= p === this.ours[i];
			for (let j = 0; j < n; j++) {
				const on = theirs[j]!;
				if (first || p !== this.ours[i] || on !== this.theirs[j]) {
					this.suit[i]![j] = this.howTheySuit(p, on);
				}
			}
		}
		this.ours = [...ours];
		this.theirs = [...theirs];
		for (let tries = 0; tries < n * n; tries++) {
			let most = first ? 0 : SETTLED;
			let one = -1;
			let two = -1;
			for (let i = 0; i < n; i++) {
				for (let j = i + 1; j < n; j++) {
					const gain = this.trade(this.plan, i, j);
					if (gain > most) {
						most = gain;
						one = i;
						two = j;
					}
				}
			}
			if (one < 0) {
				break;
			}
			swap(this.plan, one, two);
		}

		if (!sameFive) {
			this.blocks = {};
		}
		const { usual } = this;
		usual.defenseInterior = 0;
		usual.defensePerimeter = 0;
		usual.jumpBall = 0;
		for (let i = 0; i < n; i++) {
			const his = ours[i]!.compositeRating;
			usual.defenseInterior += his.defenseInterior / n;
			usual.defensePerimeter += his.defensePerimeter / n;
			usual.jumpBall += theirs[i]!.compositeRating.jumpBall / n;
		}
	}

	private cross() {
		const n = this.now.length;
		const pairs: [number, number][] = [];
		const weights: number[] = [];
		for (let i = 0; i < n; i++) {
			for (let j = i + 1; j < n; j++) {
				pairs.push([i, j]);
				weights.push(Math.exp(ANYBODY * this.trade(this.now, i, j)));
			}
		}
		swap(this.now, ...pairs[pickOne(weights)]!);
	}

	// A trip begins - or goes on, with an own board: everybody where he was.
	begin(ours: readonly T[], theirs: readonly T[], won: Won | undefined) {
		let changed = this.ours.length !== ours.length;
		for (let i = 0; i < ours.length && !changed; i++) {
			changed = ours[i] !== this.ours[i] || theirs[i] !== this.theirs[i];
		}
		if (changed) {
			this.sortOut(ours, theirs);
		} else if (won === undefined) {
			return;
		}
		this.now = [...this.plan];
		if (ours.length > 1 && Math.random() < CROSSED[won ?? "dead"]) {
			this.cross();
			if (Math.random() < CROSSED_AGAIN) {
				this.cross();
			}
		}
	}

	// Who has him as it comes to something, `seconds` after they were set (`early`:
	// how much of the defense isn't back): have two of them traded for it, and who
	// has the other one now? (`man`, `passer`: by their places on the floor.)
	trades(
		man: number,
		early: number,
		seconds: number,
		passer: number,
	): number | undefined {
		const { now, plan } = this;
		if (
			now.length < 2 ||
			Math.random() < Math.exp(-NOT_BACK * early - TRADES * seconds)
		) {
			return undefined;
		}
		const to = pickOne(
			now.map((p, i) =>
				i === man
					? 0
					: Math.exp(
							(p === plan[man] ? TO.hisOwn : 0) +
								(sizeOf(this.ours[p]!.pos) >= BIG ? TO.big : 0) +
								(i === passer ? TO.passers : 0),
						),
			),
		);
		swap(now, man, to);
		return to;
	}

	// HOW HARD HIS MAN MAKES IT: what it takes off the chance that it goes in ...
	contests(man: number, type: Kind) {
		const contest = CONTESTS[type];
		const his = this.ours[this.now[man]!]?.compositeRating;
		return contest && his
			? contest.takes *
					(his[contest.rating] -
						this.usual[contest.rating] -
						contest.size *
							(this.theirs[man]!.compositeRating.jumpBall -
								this.usual.jumpBall))
			: 0;
	}

	// ... and how much likelier than with any of the five on him (its odds) that it
	// is blocked.
	blocksIt(man: number, type: Kind) {
		const more = (this.blocks[type] ??= this.withEachOnHim(type));
		return more[this.now[man]!] ?? 1;
	}

	private withEachOnHim(type: Kind) {
		const { his, power, more } = BLOCKS[type];
		const n = this.ours.length;
		const odds: number[] = [];
		let sum = 0;
		for (const p of this.ours) {
			let blocks = this.blockers.get(p);
			if (!blocks) {
				blocks = {};
				this.blockers.set(p, blocks);
			}
			const x = (blocks[type] ??=
				Math.max(0.01, p.compositeRating.blocking + this.shift) ** power);
			odds.push(x);
			sum += x;
		}
		let usual = 0;
		for (let i = 0; i < n; i++) {
			odds[i] = more(1 + ((his - 1) * odds[i]!) / sum);
			usual += odds[i]! / n;
		}
		for (let i = 0; i < n; i++) {
			odds[i]! /= usual;
		}
		return odds;
	}
}
