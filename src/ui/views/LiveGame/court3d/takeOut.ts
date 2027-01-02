// TAKING IT OUT AFTER A BASKET: how an NBA man goes about it, nobody on him.
//
// SportVU 2015-16, 21 games: 1,154 baskets taken out and thrown in. He has it
// 0.8 s after it goes through at the median, is over the line at 1.9 and has
// thrown it in at 2.6 - one in six inside 2 s, one in nine past 4 - about the
// same from 30 ft up or down the clock and from one end of a quarter to the
// other. He does not run at a corner to throw it in from: he goes out at a
// jog or a walk (PACE), straight back from where he got it, give or take a
// couple of feet (DRIFT), a step past the line (DEEP), and has it out there a
// beat (DWELL) - none of them going with how far he came or how far he throws
// it. How he looks doing it is evaluate.ts' (see takingOut).
//
// Measured with the tools in /mnt/project-files/threads/casual-inbounds/.

import { GRAVITY } from "./bounce.ts";
import { BALL_R, COURT_H } from "./geometry.ts";
import { passAirMs } from "./learned/passAir.ts";
import { BOARD_HALF, BOARD_LOW } from "./physics.ts";
import { readAt } from "./runOut.ts";

const AT = [0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95] as const;
// (Feet a second, getting it to over the line; feet further out from
// the middle than he got it; feet past the line, his feet clear of it; ms.)
const PACE = [3.2, 3.6, 4.3, 5.1, 6, 7, 7.6] as const;
const DRIFT = [-4.3, -3.3, -1.5, -0.1, 1.2, 2.5, 3.5] as const;
const DEEP = [0.9, 0.95, 1, 1.15, 1.4, 2, 2.3] as const;
const DWELL = [0, 0, 60, 200, 380, 750, 1150] as const;
// (Tracking has the middle of a man there, not his feet. His front foot comes
// down this much farther in than an inch past the line would have it as he steps
// into the pass, a stride ahead of him: that much farther out, it is behind the
// line till he has let it go. Rule 8 III.)
const STRIDE = 1;
// (The men go this long (ms) behind where they are sent: sent sooner by it.)
const BEHIND = 220;

const read = (table: readonly number[], u: number) =>
	readAt(table, (i) => AT[i]!, u);

// Where he throws it in from, having got it `wide` feet off the middle, by
// two draws: feet off the middle (the same way), and past the line.
export const takesOutAt = (
	wide: number,
	u: number,
	v: number,
): { wide: number; deep: number } => ({
	wide: wide + (wide < 0 ? -1 : 1) * read(DRIFT, u),
	deep: read(DEEP, v) + STRIDE,
});

// THE GLASS IN HIS WAY. Thrown so far that it is still going up as it gets to
// the board (`glass`, where that is along the floor), a pass from behind the
// basket goes into the back of it. So he takes it out to one side, the nearer,
// from where he can throw it by the edge of it: this far from it (feet).
const BY_GLASS = 0.9;
// (Up over his head as it leaves his hands, feet; and as slow as men throw
// one that far.)
const LETS_GO = 7;
const SLOW = 0.1;
type Pt = { x: number; y: number };
export const byTheGlass = (out: Pt, to: Pt, glass: number): Pt => {
	const along = (glass - out.x) / (to.x - out.x);
	if (!(along > 0 && along < 1)) {
		return out;
	}
	const s =
		passAirMs("over", Math.hypot(to.x - out.x, to.y - out.y), SLOW) / 1000;
	const up = LETS_GO + (GRAVITY / 2) * s * s * along * (1 - along);
	const wide = out.y + (to.y - out.y) * along - COURT_H / 2;
	const clear = BOARD_HALF + BY_GLASS;
	if (up < BOARD_LOW - BALL_R || Math.abs(wide) >= clear) {
		return out;
	}
	const [a, b] = [-clear, clear].map(
		(edge) => (COURT_H / 2 + edge - to.y * along) / (1 - along),
	) as [number, number];
	return { x: out.x, y: Math.abs(a - out.y) < Math.abs(b - out.y) ? a : b };
};

// How long (ms) he takes to go `feet` with it and how long he has it out there,
// by two draws - in a hurry, as the quicker half of them. With `within` ms for
// the two of them (when the clock has it back in play), as near that as men
// come: all there is over is spent out there, and short of time he goes
// quicker, down to `least` ms.
export const takeOutTimes = (
	feet: number,
	u: number,
	v: number,
	quick: boolean,
	within?: number,
	least = 0,
): { going: number; dwell: number } => {
	const going = (feet / read(PACE, quick ? 0.5 + u / 2 : u)) * 1000 - BEHIND;
	const dwell = read(DWELL, quick ? v / 2 : v);
	if (within === undefined) {
		return { going: Math.max(least, going), dwell };
	}
	const stays = Math.min(dwell, Math.max(0, within) * 0.25);
	const goes = Math.max(least, Math.min(going, within - stays));
	return { going: goes, dwell: Math.max(0, within - goes) };
};
