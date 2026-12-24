import { HUDDLE_BEAT, type Beat } from "./timeline.ts";

// A DEAD BALL, THE WAY IT IS SHOWN ON TV. A broadcast never runs anything
// through quicker: the whistle goes, the game's camera has it a moment more,
// and then the picture cuts to a long lens in tight on a man - who scored, who
// was called for it, who is off to the line - for two or three seconds as
// slow as life. And from him straight back to the game's camera, the ball about to
// be put in play again. (Nuggets at Clippers and 76ers at Hornets, December
// 2026, shot by shot: 43 such looks, 2.2 seconds the median one, half of them
// between 1.3 and 2.9 - every one a straight cut in and a straight cut out.)
//
// So here: how each dead stretch of the game as staged is covered. All of
// it worked out as the game is staged, the same on every device: the looks,
// and what of the stretch is never seen - cut past from the look before it
// to the picture after it, no time in the show (see show.ts's gaps). How the
// look itself is shot - from where, how tight - is the drawing's (see
// scene.ts tightAim): it takes no more time or less for it.

// In tight on one of these men (the first one there is a clear shot of),
// from when to when.
export type Tight = { t0: number; t1: number; pids: number[] };

// What a dead stretch comes to: whom to look at, and for how long (ms, of
// life). None: nobody.
export type Look = { pids: number[]; ms: number };

// The game's camera is back this long (ms) before what happens next begins.
const BACK_BEFORE = 650;
// A stretch with less than this left over past its look and that is not cut
// past at all: the look goes on through it. And no look is shorter than this.
const NOT_WORTH = 700;
const LOOK_LEAST = 1300;
// Two dead stretches this near each other with nothing happening between
// them are one.
const ONE_OF = 2500;
// (Out of a break's picture, nothing played since: no longer after it.)
const OUT_OF = 12_000;

type Span = [number, number];
type Spans = readonly (readonly [number, number])[];

// (`dead`: the dead stretches, ascending, each from when what stopped play has
// sunk in till what comes next is about to begin. `views`: the pictures over
// a break - the huddle, the building - in order: cut to and from straight.
// `whom`: whom the look is of, for what is on between the two.)
export const coverDead = (
	dead: readonly Span[],
	beats: readonly Beat[],
	views: readonly { t0: number; t1: number }[],
	whom: (t0: number, out: boolean) => Look | undefined,
): { skips: Span[]; tights: Tight[] } => {
	const skips: Span[] = [];
	const tights: Tight[] = [];
	const played = (a: number, b: number) =>
		beats.some(
			(x) =>
				x.type !== "sub" &&
				!HUDDLE_BEAT.test(x.type) &&
				x.actionStart > a &&
				x.actionStart < b,
		);
	const happens = (a: number, b: number) =>
		played(a, b) || views.some((v) => v.t0 < b + 1 && v.t1 > a - 1);
	const spans: Span[] = [];
	for (const [a, b] of dead) {
		const last = spans.at(-1);
		if (last && a - last[1] <= ONE_OF && !happens(last[1], a)) {
			last[1] = b;
		} else {
			spans.push([a, b]);
		}
	}
	for (const [from, b] of spans) {
		// (Into a view of the break: straight from the look, or to it. Out of
		// one: the game's camera is a cut away already.)
		const into = views.some((v) => Math.abs(v.t0 - b) < VIEW_NEAR);
		const last = views.findLast((v) => v.t1 <= from + 1);
		const out = !!last && from - last.t1 < OUT_OF && !played(last.t1, from);
		// (Straight from it, nothing of the game's camera between.)
		const a = out && from - last.t1 < FLASH_MOST ? last.t1 : from;
		const to = into ? b : b - BACK_BEFORE;
		const look = whom(a, out);
		if (to - a < (look ? LOOK_LEAST : NOT_WORTH)) {
			// (Too short to leave: played as it is.)
			continue;
		}
		if (!look) {
			if (out || into) {
				skips.push([a, to]);
			}
			continue;
		}
		const t1 = to - a - look.ms < NOT_WORTH ? to : a + look.ms;
		tights.push({ t0: a, t1, pids: look.pids });
		if (t1 < to) {
			skips.push([t1, to]);
		}
	}
	return { skips, tights };
};
const VIEW_NEAR = 60;
const FLASH_MOST = 900;

// WHAT OF `list` IS NOT IN `holes`, no piece of it shorter than `least`.
export const without = (
	list: readonly Span[],
	holes: readonly Span[],
	least = 1,
): Span[] => {
	let out: Span[] = list.map(([a, b]) => [a, b]);
	for (const [h0, h1] of holes) {
		out = out.flatMap(([a, b]): Span[] =>
			b <= h0 || a >= h1
				? [[a, b]]
				: (
						[
							[a, h0],
							[h1, b],
						] as Span[]
					).filter(([x, y]) => y - x > 0),
		);
	}
	return out.filter(([a, b]) => b - a >= least);
};
// (The look on at t, if any.)
export const tightAt = (
	list: readonly Tight[] | undefined,
	t: number,
): Tight | undefined => {
	const k = list?.findLastIndex((x) => x.t0 <= t) ?? -1;
	const s = k >= 0 ? list![k] : undefined;
	return s && t < s.t1 ? s : undefined;
};
// These in order, those that meet as one.
export const joinedUp = (list: readonly Span[]): Span[] => {
	const out: Span[] = [];
	for (const [a, b] of [...list].sort((x, y) => x[0] - y[0])) {
		const last = out.at(-1);
		if (last && a <= last[1]) {
			last[1] = Math.max(last[1], b);
		} else {
			out.push([a, b]);
		}
	}
	return out;
};
// (What comes after the look on at t, or about to be: what is cut past from
// it, if anything. And whether the picture from `a` on to `b` went past any.)
export const skipAfter = (
	skips: Spans | undefined,
	on: Tight,
): Spans[number] | undefined => skips?.find(([a]) => Math.abs(a - on.t1) < 1);
export const skippedIn = (
	skips: Spans | undefined,
	a: number,
	b: number,
): boolean => !!skips?.some(([x, y]) => a <= x + 1 && b >= y - 1);
