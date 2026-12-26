// THE GAME'S OWN TIME, PICTURE BY PICTURE, SAID IN THE 3D LOG. How the frames
// came (see frameLine.ts, far/onScreen.ts) is how many of them were up on time:
// one with the game stood still in it counts as good as any other. That is
// just what is seen of it, though - everybody stopped a moment in the middle
// of a play - and a log of nothing but frames on time said a game was smooth
// that stuttered at every line (see show.ts goesBy). So each picture's moment
// against the one before it, by how fast the game goes there: the same again
// (`stood`), or further from an even step than anybody would miss.
import { logLine } from "./runLog.ts";

const EVERY_MS = 10_000;
// (Further apart than this, no two frames in a row.)
const APART_MS = 120;
// (Shares of an even step.)
const STOOD = 0.25;
const SHORT = 0.6;
const LONG = 1.6;
// (Cut to somewhere else, not stepped: further than so many steps.)
const CUT_STEPS = 12;
const SAID_MOST = 8;

export type GameSteps = {
	now: number;
	at: number;
	from: number;
	n: number;
	stood: number;
	uneven: number;
	// (Stood still, how long it is so far, ms - and the longest, and each: when
	// and how long.)
	still: number;
	longest: number;
	each: { now: number; ms: number }[];
};
export const makeGameSteps = (): GameSteps => ({
	now: Number.NaN,
	at: 0,
	from: Number.NaN,
	n: 0,
	stood: 0,
	uneven: 0,
	still: 0,
	longest: 0,
	each: [],
});

// The picture at `now` (ms) is of `at` in the game, which goes `pace` times as
// fast there - `on`: in the light, and going on (neither paused nor held for
// anything known).
export const gameStepped = (
	g: GameSteps,
	now: number,
	at: number,
	pace: number,
	on: boolean,
	say: (text: string) => void = logLine,
) => {
	const by = (at - g.at) / ((now - g.now) * pace);
	const next = on && now > g.now && now - g.now < APART_MS;
	if (next && by >= 0 && by < CUT_STEPS) {
		g.n += 1;
		if (by < STOOD) {
			g.stood += 1;
			if (g.still === 0) {
				g.each.push({ now, ms: 0 });
			}
			g.still += now - g.now;
			g.each.at(-1)!.ms = g.still;
			g.longest = Math.max(g.longest, g.still);
		} else {
			g.still = 0;
			g.uneven += by < SHORT || by > LONG ? 1 : 0;
		}
	} else {
		g.still = 0;
	}
	g.now = on ? now : Number.NaN;
	g.at = at;
	if (Number.isNaN(g.from)) {
		g.from = now;
	}
	if (now - g.from < EVERY_MS) {
		return;
	}
	if (g.n > 0) {
		const each = g.each
			.slice(0, SAID_MOST)
			.map((x) => `${((now - x.now) / 1000).toFixed(1)} (${Math.round(x.ms)})`);
		say(
			`the game's own time: ${g.n} pictures, it stood still on ${g.stood}${g.stood > 0 ? `, the longest ${Math.round(g.longest)} ms` : ""}, ${g.uneven} more uneven${each.length > 0 ? `; stood, s before this (ms): ${each.join(", ")}` : ""}`,
		);
	}
	g.from = now;
	g.n = 0;
	g.stood = 0;
	g.uneven = 0;
	g.longest = 0;
	g.each = g.still > 0 ? [{ now, ms: g.still }] : [];
};
