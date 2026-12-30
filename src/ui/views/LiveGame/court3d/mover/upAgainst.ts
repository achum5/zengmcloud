import type { Act, CourtTimeline, Track } from "../director.ts";
import { baseOf } from "../poses.ts";
import { hash01 } from "../stepper.ts";
import { MEN_AT_IT } from "./meetsFilm.ts";

// UP AGAINST ANOTHER MAN, neither of them shooting: a man set where another runs into him,
// the man who has to get by him, one with his back into a man for a board, the man working
// round him from behind. When, against whom, and which real man he does it like - the rest
// is his own: taught by real men at it (see mover.ts Contact), he gets low before he is
// hit, gives as he is, gets a shoulder by.
type Meets = {
	// Set, to be run into (1), or on his way through (-1). And his back into the other man
	// (1), or behind the man who has it so (-1).
	stands: -1 | 0 | 1;
	back: -1 | 0 | 1;
	// (Which of the real men are at the same: see meetsFilm.ts.)
	kind: 0 | 1 | 2 | 3;
};
const MEETS: Partial<Record<string, Meets>> = {
	screen: { stands: 1, back: 0, kind: 0 },
	getOver: { stands: -1, back: 0, kind: 1 },
	boxOut: { stands: 0, back: 1, kind: 2 },
	fight: { stands: 0, back: -1, kind: 3 },
};
export type Meeting = Meets & {
	// From when to when the game has them at it, and when they are nearest.
	from: number;
	till: number;
	t: number;
	who: Track;
};
export const isUpAgainst = (a: Act): boolean =>
	!a.flash && !a.quiet && MEETS[baseOf(a.anim)] !== undefined;

// The other man is whoever of theirs he is up against: nearest over it, looked at so often
// (ms). Nobody nearer than this, feet, and there is nobody to be up against: a man set for
// a screen stands there all the same.
const EACH = 60;
const ROUND = 180;
const NEAR = 5;
const kept = new WeakMap<Act, Meeting | null>();
export const meetingOf = (
	tl: CourtTimeline,
	tr: Track,
	a: Act,
	spot: (tr: Track, t: number) => { x: number; y: number },
): Meeting | undefined => {
	const had = kept.get(a);
	if (had !== undefined) {
		return had ?? undefined;
	}
	const is = MEETS[baseOf(a.anim)]!;
	let best: { d: number; t: number; who: Track } | undefined;
	for (const who of tl.tracks.values()) {
		if (who.pid < 0 || who.team === tr.team) {
			continue;
		}
		for (let t = a.t0 - ROUND; t <= a.t1 + ROUND; t += EACH) {
			const me = spot(tr, t);
			const him = spot(who, t);
			const d = Math.hypot(me.x - him.x, me.y - him.y);
			if (!best || d < best.d) {
				best = { d, t, who };
			}
		}
	}
	const at =
		best && (best.d < NEAR || is.stands === 1)
			? { ...is, from: a.t0, till: a.t1, t: best.t, who: best.who }
			: null;
	kept.set(a, at);
	return at ?? undefined;
};

// WHICH REAL MAN HE DOES IT LIKE (each of them himself, and as in a mirror): the one going
// most as he does - where he comes from and goes on to, how he turns, where the other man
// is from him - and of those like it one more than another, his own way of it. How that man
// is as they are nearest he is told, off his own hips, in the floor's axes: his right and
// left wrists, his right ankle from his left, how high his hips are, how his chest is over
// them. (Feet of a typical man.)
export type Like = {
	man: number;
	mirror: boolean;
	at: readonly number[];
};
const ROW = 25;
const MEN = MEN_AT_IT.length / ROW;
// When his way is looked at, and the other man's place, off the moment they are nearest, ms.
const WAY = 500;
const OTHER = 333;
// A foot off on his way, a turn (radians) and the other man (feet, less the further off) so
// far out count one; how much of each; and how much is his own way of it.
const OFF_WAY = 1.1;
const OFF_TURN = 0.5;
const COUNTS = [1.2, 0.3, 0.4] as const;
// (His way is told apart further out than the rest: a man at a walk is not to be like one
// at a run only because both are more than so far off.)
const WAY_MOST = 3.5;
const OWN = 0.3;
// (Set for a screen and going nowhere, a man stands with his feet this far apart, feet.)
const SET_WIDE = 2.9;
const least = (v: number, most: number) => Math.min(v, most) ** 2;
export const likeWhom = (
	{ kind, t: t0 }: Meeting,
	him: {
		at: (t: number) => readonly [number, number];
		faces: (t: number) => number;
		other: (t: number) => readonly [number, number];
	},
	pid: number,
): Like => {
	const [x0, y0] = him.at(t0);
	const y = him.faces(t0);
	const [c, s] = [Math.cos(y), Math.sin(y)];
	// (Ahead of him, and to his left.)
	const off = (
		from: readonly number[],
		to: readonly number[],
		a = c,
		b = s,
	) => {
		const dx = to[0]! - from[0]!;
		const dy = to[1]! - from[1]!;
		return [dx * a + dy * b, dy * a - dx * b] as const;
	};
	const way = [-WAY, WAY].map((d) => off([x0, y0], him.at(t0 + d)));
	const turn = [-WAY, WAY].map((d) => {
		const v = him.faces(t0 + d) - y;
		return Math.atan2(Math.sin(v), Math.cos(v));
	});
	const other = [-OTHER, 0, OTHER].map((d) => {
		const f = him.faces(t0 + d);
		return off(him.at(t0 + d), him.other(t0 + d), Math.cos(f), Math.sin(f));
	});
	const pace =
		(Math.hypot(...way[0]!) + Math.hypot(...way[1]!)) / ((2 * WAY) / 1000);
	const set = kind === 0 ? Math.max(0, Math.min(1, (5.5 - pace) / 3)) : 0;
	let best = Infinity;
	let is = { man: 0, m: 1 };
	for (let man = 0; man < MEN; man++) {
		const o = man * ROW;
		if (MEN_AT_IT[o] !== kind) {
			continue;
		}
		const v = (k: number) => MEN_AT_IT[o + k]! / 10;
		for (const m of [1, -1]) {
			let cost = v(1) + OWN * hash01(pid, 2 * man + (m < 0 ? 1 : 0));
			for (let k = 0; k < 2; k++) {
				const w = way[k]!;
				const d = Math.hypot(w[0] - v(2 + 2 * k), w[1] - m * v(3 + 2 * k));
				cost += COUNTS[0] * least(d / OFF_WAY, WAY_MOST);
				const u = Math.abs(turn[k]! - (m * v(6 + k)) / 10);
				cost += COUNTS[1] * least(u / OFF_TURN, 1.8);
			}
			for (let k = 0; k < 3; k++) {
				const r = other[k]!;
				const d = Math.hypot(r[0] - v(8 + 2 * k), r[1] - m * v(9 + 2 * k));
				const far = 1 + 0.35 * Math.hypot(r[0], r[1]);
				cost += (k === 1 ? 1.5 : 0.75) * COUNTS[2] * least(d / far, 2.2);
			}
			const wide = Math.hypot(v(20), v(21));
			cost += set * 0.8 * least(Math.max(0, SET_WIDE - wide) / 0.7, 1.6);
			if (cost < best) {
				best = cost;
				is = { man, m };
			}
		}
	}
	const o = is.man * ROW;
	const { m } = is;
	const v = (k: number) => MEN_AT_IT[o + k]! / 10;
	// (Off the floor's axes: that way round, from the way he faces then.)
	const out = (a: number, l: number) => [a * c - l * s, a * s + l * c] as const;
	const [right, left] = m > 0 ? [14, 17] : [17, 14];
	return {
		man: is.man,
		mirror: m < 0,
		at: [
			...out(v(right), m * v(right + 1)),
			v(right + 2),
			...out(v(left), m * v(left + 1)),
			v(left + 2),
			...out(m * v(20), v(21)),
			v(22) / 10,
			...out(v(23), m * v(24)),
		],
	};
};
