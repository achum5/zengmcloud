import { ANIMS, type AnimName } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// WHERE SOMEBODY IS IN A LOOP AT A TIME (see poses.ts ANIMS), played on the
// clock: anybody not staged off a possession - the bench, the coaches and
// officials, everybody in a scene (see draftStage.ts castState).
//
// A rhythm - clapping, walking, dancing - goes round at its own beat. But a
// way of standing or sitting, or talking with his hands, has none: a man
// shifts his weight when he feels like it, stays there a while, and shifts
// back or on. Played round and round at one speed it is a pendulum, and
// four men stood in a row are four of them. So those go from one of their
// frames to the next in his own time: a move over as long as it takes, then
// held, for longer or shorter each time - and round the frames one way, the
// other way, or out and back.

// (At its own beat, whatever its speed: on his knees wiping the floor.)
const RHYTHM = new Set<AnimName>(["wipe"]);
// (As slow as this - frames a second - it is a way of being, not a beat.)
const EASY_FPS = 1.8;
// How long each stretch is, of the loop's own: the slowest of them (a
// weight shift) held longer.
const longOf = (fps: number) => (fps <= 0.6 ? 1.5 : 1.1);
// How much of a stretch either end of it is moved by, at the most.
const UNEVEN = 0.32;
// How long the move itself takes (ms): so much of the loop's own frame,
// between these.
const MOVE = { of: 0.62, least: 320, most: 1250 } as const;

export const isEasyLoop = (anim: AnimName): boolean => {
	const a = ANIMS[anim];
	return a.kind === "loop" && a.fps <= EASY_FPS && !RHYTHM.has(anim);
};

// Which frame he is at after `j` stretches of a round of them (n: back where
// he began), the way this round goes.
const walked = (way: number, n: number, j: number) => {
	if (way < 0.3) {
		return j;
	}
	if (way < 0.6) {
		return -j;
	}
	// (Out so far and back, then a little the other way and back.)
	const out = Math.ceil(n / 4);
	const back = 2 * out;
	const rest = (n - back) >> 1;
	const at =
		j <= back
			? out - Math.abs(out - j)
			: -Math.max(0, rest - Math.abs(rest - (j - back)));
	return way < 0.8 ? at : -at;
};

// The stretch he is in at T (in stretches, `off` his own way into them):
// from when to when, how long the move at the start of it takes (ms), and
// from which frame to which.
type Stretch = {
	off: number;
	from: number;
	to: number;
	move: number;
	f0: number;
	f1: number;
};
const stretchAt = (
	fps: number,
	n: number,
	h: number,
	T: number,
	off: number,
): Stretch => {
	const own = 1000 / fps;
	const span = own * longOf(fps);
	// (Where the k-th stretch begins.)
	const edge = (k: number) => k + UNEVEN * (hash01(h, 2 * k + 101) * 2 - 1);
	let k = Math.floor(T);
	if (T < edge(k)) {
		k--;
	} else if (T >= edge(k + 1)) {
		k++;
	}
	const from = edge(k);
	const to = edge(k + 1);
	const round = Math.floor(k / n);
	const j = k - round * n;
	const way = hash01(h, 2 * round + 100);
	return {
		off,
		from,
		to,
		move: Math.min(
			(to - from) * span,
			Math.max(MOVE.least, Math.min(MOVE.most, own * MOVE.of)),
		),
		f0: walked(way, n, j),
		f1: walked(way, n, j + 1),
	};
};
// (The one each was last in, by what he does and his seed: they are in it
// for seconds, asked every frame.)
const STRETCHES = new Map<AnimName, Map<number, Stretch>>();

// `seed`: his own (so men doing the same are none of them in step).
export const loopPhase = (anim: AnimName, t: number, seed: number): number => {
	const a = ANIMS[anim];
	if (a.kind !== "loop") {
		return t / 1000;
	}
	if (!isEasyLoop(anim)) {
		return (t / 1000) * (a.fps / a.n) + seed;
	}
	const span = (1000 / a.fps) * longOf(a.fps);
	const h = Math.round(seed * 1000);
	let mine = STRETCHES.get(anim);
	if (!mine) {
		mine = new Map();
		STRETCHES.set(anim, mine);
	}
	let s = mine.get(h);
	const T = t / span + (s ? s.off : hash01(h, 17) * 64);
	if (!s || T < s.from || T >= s.to) {
		s = stretchAt(a.fps, a.n, h, T, s?.off ?? hash01(h, 17) * 64);
		if (mine.size > 200) {
			mine.clear();
		}
		mine.set(h, s);
	}
	const u = Math.min(1, ((T - s.from) * span) / s.move);
	return (s.f0 + (s.f1 - s.f0) * u * u * (3 - 2 * u)) / a.n;
};

// HIS BREATH AT EASE (-1 breathed out, 1 in): in quicker than out, a dozen
// or so to the minute, his own time - and never still, however long he
// stands there.
const BREATH_MS = [3600, 5200] as const;
const BREATH_IN = 0.42;
export const breathOf = (pid: number, t: number): number => {
	const ms = BREATH_MS[0] + (BREATH_MS[1] - BREATH_MS[0]) * hash01(pid, 61);
	const f = t / ms + hash01(pid, 62);
	const u = f - Math.floor(f);
	return u < BREATH_IN
		? -Math.cos((Math.PI * u) / BREATH_IN)
		: Math.cos((Math.PI * (u - BREATH_IN)) / (1 - BREATH_IN));
};
