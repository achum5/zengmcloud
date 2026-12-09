// LONG PAINTING ON THE PAGE, A LITTLE AT A TIME BETWEEN FRAMES - never all
// of it in one frame of the game (the people in the seats on the floor, on
// a phone most of a second: see arena.ts courtsideFor). Each painting a
// list of steps (a generator: each `yield` a place it can stop, or a
// promise to wait on - its pictures coming in), as many of them each time
// round as take SLICE_MS; one painting at a time, in the order asked for.
// One not asked for lately is let go of, all it had made with it (it may
// never be wanted again: what was wanted instead came first), and begun
// again if it is.

import { betweenFrames } from "./betweenFrames.ts";

const SLICE_MS = 3;
// (Not asked for in this long: let go of.)
const IDLE_MS = 500;

export type Sliced<T> = {
	// Asked for: what it made, if it is done - begun, or carried on, between
	// frames if not (`now`: the rest of it there and then - under black,
	// unseen).
	ask: (now?: boolean) => T | undefined;
	// What it made, if it is done (not asking for it).
	made: () => T | undefined;
};

type Going = {
	step: () => boolean;
	drop: () => void;
	askedAt: number;
	waiting: boolean;
};
const queue: Going[] = [];
let turnAsked = false;

// (Just after one of the game's frames, if it is being drawn: not one of a
// fast screen's in between - see betweenFrames.ts.)
const sliceTurns = betweenFrames();
const turnSoon = () => {
	if (!turnAsked) {
		turnAsked = true;
		sliceTurns(turn);
	}
};
const turn = () => {
	turnAsked = false;
	const from = performance.now();
	for (const g of queue.filter((g) => from - g.askedAt >= IDLE_MS)) {
		g.drop();
	}
	while (performance.now() - from < SLICE_MS) {
		const g = queue.find((g) => !g.waiting);
		if (!g) {
			// (Each waiting on its pictures, or none left.)
			return;
		}
		g.step();
	}
	turnSoon();
};

export const sliced = <T>(
	make: () => Generator<unknown, T, void>,
): Sliced<T> => {
	let steps: Generator<unknown, T, void> | undefined;
	let done: { made: T } | undefined;
	// (Each time it is begun anew: a promise from one let go of is not
	// waited on.)
	let run = 0;
	const out = () => {
		const i = queue.indexOf(g);
		if (i >= 0) {
			queue.splice(i, 1);
		}
	};
	const g: Going = {
		askedAt: 0,
		waiting: false,
		step: () => {
			steps ??= make();
			const r = steps.next();
			if (r.done) {
				done = { made: r.value };
				steps = undefined;
				out();
				return true;
			}
			if (r.value instanceof Promise) {
				g.waiting = true;
				const mine = run;
				const back = () => {
					if (mine === run) {
						g.waiting = false;
						turnSoon();
					}
				};
				r.value.then(back, back);
			}
			return false;
		},
		drop: () => {
			steps = undefined;
			g.waiting = false;
			run += 1;
			out();
		},
	};
	return {
		ask: (now = false) => {
			if (done) {
				return done.made;
			}
			if (now) {
				// (Not waiting on its pictures: taken as they are.)
				for (let finished = false; !finished;) {
					finished = g.step();
				}
				g.waiting = false;
				run += 1;
				return done!.made;
			}
			g.askedAt = performance.now();
			if (!queue.includes(g)) {
				queue.push(g);
			}
			turnSoon();
			return undefined;
		},
		made: () => done?.made,
	};
};
