import { uniform } from "../../../common/random.ts";
import type { PlayerGameSim } from "./index.ts";

// WHO PLAYS, AND FOR HOW LONG (the realistic engine, realistic.ts). An NBA coach
// changes men at about 25 stops in a game, two at a time, and leaves the rest of
// it alone: a starter plays his first eight minutes, sits five, and comes back.
//
// So each man has legs: they go while he is on the floor, and come back on the
// bench. At a stop the coach looks at the most spent of his five first, and sends
// in the first man on his bench who would clearly do better now than him. Clearly,
// because a change costs something: that is what makes turns on the floor long.
//
// Tuned on 1,200 games against the NBA's 2023-24 (how long turns are, minutes by
// rank, who is on the floor when), with every man's minutes held to what the
// original sim gives him (threads/sim-engine/README.md).

// Legs lost by a minute on the floor, the part of that his endurance has a say
// in, and legs back by a minute on the bench. Nobody is ever more spent than this.
const PLAYED = 0.044;
const BY_ENDURANCE = 0.29;
const RESTED = 0.043;
const SPENT = 0.3;

// How much better the man coming in has to be: at a whistle, at a timeout or
// between quarters, and than a starter opening a half
const CLEARLY = { whistle: 0.275, break: 0.211, opening: 0.5 };

// A coach's eye for who has it tonight, a turn at a time: this far off either way
const EYE = 0.104;

// What a five is worth without enough men to bring the ball up, or big enough for
// the inside, and without either
const LOPSIDED = [1, 0.84, 0.84 ** 2];

// How much more he plays the better man than the better man is better. More still
// when men tire less, as in the playoffs.
const PLAYS_THE_BEST = 1.35;

// Two guards or a point guard, two forwards or a center: what each man is of
// either
const guard = ({ pos }: PlayerGameSim) =>
	pos === "PG" ? 2 : pos === "C" ? 0 : pos.includes("G") ? 1 : 0;
const big = ({ pos }: PlayerGameSim) =>
	pos === "C" ? 2 : pos === "PG" ? 0 : pos.includes("F") ? 1 : 0;
const needed = (men: number) => (men >= 5 ? 2 : men >= 3 ? 1 : 0);

const eye = () => uniform(1 - EYE, 1 + EYE);

export class Coach {
	// Everything here is in roster order
	players: PlayerGameSim[];
	legs: number[];
	seen: number[];
	value: number[];
	wear: number[];
	guard: number[];
	big: number[];
	settledAt = 0;

	constructor(
		players: PlayerGameSim[],
		// How fast men do, 1 in a usual game, and times PLAYS_THE_BEST
		{ tires, playsTheBest }: { tires: number; playsTheBest: number },
	) {
		this.players = players;
		this.legs = players.map(() => 1);
		this.seen = players.map(eye);
		this.guard = players.map(guard);
		this.big = players.map(big);
		const power = (PLAYS_THE_BEST * playsTheBest) / Math.sqrt(tires);
		this.value = players.map((p) => Math.max(1, p.valueNoPot) ** power);
		this.wear = players.map(
			(p) =>
				PLAYED *
				(1 +
					BY_ENDURANCE * (2 * (1 - p.compositeRating.endurance) * tires - 1)),
		);
	}

	play(i: number, minutes: number) {
		this.legs[i] = Math.max(SPENT, this.legs[i]! - minutes * this.wear[i]!);
	}

	sit(i: number, minutes: number) {
		this.legs[i] = Math.min(1, this.legs[i]! + minutes * RESTED);
	}

	// What has been played since he last looked, by these [seconds into the game]
	settle(now: number, on: PlayerGameSim[]) {
		const minutes = (now - this.settledAt) / 60;
		this.settledAt = now;
		for (let i = 0; i < this.players.length; i++) {
			if (on.includes(this.players[i]!)) {
				this.play(i, minutes);
			} else {
				this.sit(i, minutes);
			}
		}
	}

	halftime(now: number) {
		this.legs.fill(1);
		this.settledAt = now;
	}

	// A game picked up partway: everybody's turns on the floor so far, since the
	// half began
	playedSoFar(
		turns: (readonly (readonly [number, number])[])[],
		half: number,
		now: number,
	) {
		this.halftime(now);
		for (const [i, his] of turns.entries()) {
			let at = half;
			for (const [on, off] of his) {
				const from = Math.max(on, half);
				const to = Math.min(off, now);
				if (to > from) {
					this.sit(i, (from - at) / 60);
					this.play(i, (to - from) / 60);
					at = to;
				}
			}
			this.sit(i, (now - at) / 60);
		}
	}

	// The five he wants out there, in the places of the ones they come in for.
	changes({
		on,
		worth,
		stop,
		stays,
		restNears,
	}: {
		on: PlayerGameSim[];

		// What each is worth tonight besides how good he is and his legs
		// (-Infinity: he can't play)
		worth: number[];

		stop: keyof typeof CLEARLY;

		// He is at the line
		stays?: PlayerGameSim;

		// How near the long rest is, when legs count less: 0 while it is far off
		restNears: number;
	}) {
		const { players } = this;
		const numPlayers = players.length;
		// (Everybody by his place on the roster; -1: nobody of his)
		const spots = on.map((p) => players.indexOf(p));
		const score: number[] = [];
		let bestOnBench = -Infinity;
		for (let i = 0; i < numPlayers; i++) {
			const legs = (this.legs[i]! + restNears) / (1 + restNears);
			const his = worth[i]! * this.value[i]! * legs * this.seen[i]!;
			score.push(his);
			if (his > bestOnBench && !spots.includes(i)) {
				bestOnBench = his;
			}
		}
		const bar = 1 - CLEARLY[stop];
		const need = needed(on.length);
		let guards = 0;
		let bigs = 0;
		for (const i of spots) {
			guards += this.guard[i]!;
			bigs += this.big[i]!;
		}
		const lopsided = (guards: number, bigs: number) =>
			LOPSIDED[Number(guards < need) + Number(bigs < need)]!;

		// (The most spent first, and as they stand if two are as spent)
		const order = spots.map((_, spot) => spot);
		for (let k = 1; k < order.length; k++) {
			const spot = order[k]!;
			const his = score[spots[spot]!]!;
			let at = k;
			while (at > 0 && score[spots[order[at - 1]!]!]! > his) {
				order[at] = order[at - 1]!;
				at -= 1;
			}
			order[at] = spot;
		}

		for (const spot of order) {
			const i = spots[spot]!;
			if (players[i] === stays) {
				continue;
			}
			// (One who can't go on is changed for the best there is. Otherwise it is
			// the first man on the bench who clears the bar.)
			const mustGo = score[i] === -Infinity;
			const before = lopsided(guards, bigs);
			const edge = (mustGo ? 1 : bar) / before;
			let best = score[i]!;
			if (bestOnBench * edge <= best) {
				continue;
			}
			guards -= this.guard[i]!;
			bigs -= this.big[i]!;
			let next = -1;
			for (let j = 0; j < numPlayers; j++) {
				const atMost = score[j]! * edge;
				if (atMost <= best || spots.includes(j)) {
					continue;
				}
				const his =
					atMost * lopsided(guards + this.guard[j]!, bigs + this.big[j]!);
				if (his > best) {
					next = j;
					best = his;
					if (!mustGo) {
						break;
					}
				}
			}

			const comes = next === -1 ? i : next;
			spots[spot] = comes;
			guards += this.guard[comes]!;
			bigs += this.big[comes]!;
			if (next !== -1) {
				this.seen[next] = eye();
				this.seen[i] = eye();
			}
		}
		return spots.map((i) => players[i]!);
	}
}
