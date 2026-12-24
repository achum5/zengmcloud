import { COURT_W, dist, type Pt, type Side } from "./geometry.ts";
import { bodyOf, poseAt, skeleton } from "./poses.ts";
import { sameEverywhere } from "./sameMath.ts";
import { hash01 } from "./stepper.ts";

// THE TWO TEAMS TOGETHER AFTER A GAME, the NBA's way - no line. Every man
// there, the bench as well as the five on the floor, makes his way out onto
// it, comes across one of the other team, then another - a hand, a hand and a
// pat, a hug, a word - and, done, drifts off to the locker room in his own
// time. Who meets whom comes out of where they all are and when each is free:
// the first of them free goes to whoever of theirs he can be with soonest.
//
// The director walks them through it (see its mingle): here is who is next,
// where two of them meet, and how each of them goes about it.

// How a game that has just ended is taken: an ordinary one, up off the bench
// in their own time and a stroll; a big one (a close playoff game won, a
// series), quicker about all of it.
export type Mood = "easy" | "big";
type Pace = {
	// The first of a bench up this long after the horn, the last of them this
	// much later (ms).
	up: number;
	spread: number;
	// Walking out, and from one man to the next (feet a second).
	walk: number;
};
export const PACES: Record<Mood, Pace> = {
	easy: { up: 700, spread: 4200, walk: 4.4 },
	big: { up: 300, spread: 1600, walk: 6.6 },
};
// Off to the locker room (feet a second).
export const LEAVE_PACE = 4.2;

// One of them: when he is free next, and from where; how many of theirs he
// means to see yet, and whom he has.
export type Mingler = {
	pid: number;
	team: Side;
	ready: number;
	at: Pt;
	left: number;
	met: Set<number>;
};

// How many of the other team he sees: those who played each other most -
// on the floor at the end of it - more than the men off the bench.
export const wantsOf = (pid: number, seed: number, played: boolean): number =>
	(played ? 2 : 1) + (hash01(pid * 17 + 5, seed) < 0.6 ? 1 : 0);

// He'll hang about for a man this long (ms) - or, having seen one of theirs
// already, calls it a night.
const PATIENCE = 3500;
// Not always the very nearest: another as good as this much sooner (ms).
const LIKES = 900;

// The next two to meet, the first free man left first; none, all of them
// done. (Anybody who has seen nobody yet has somebody to see, a man through
// with it all gone back to if need be.)
export const nextPair = (
	men: readonly Mingler[],
	pace: number,
	seed: number,
): readonly [Mingler, Mingler] | undefined => {
	for (;;) {
		let a: Mingler | undefined;
		for (const m of men) {
			if (m.left > 0 && (!a || m.ready < a.ready)) {
				a = m;
			}
		}
		if (!a) {
			return undefined;
		}
		const him = a;
		const soonest = (of: readonly Mingler[]) => {
			let best: Mingler | undefined;
			let least = Infinity;
			let at = 0;
			for (const b of of) {
				if (b.team === him.team || him.met.has(b.pid)) {
					continue;
				}
				const go = (dist(him.at, b.at) / pace) * 1000;
				const by = Math.max((him.ready + b.ready + go) / 2, him.ready, b.ready);
				const cost = by + hash01(him.pid * 31 + b.pid, seed) * LIKES;
				if (cost < least) {
					least = cost;
					best = b;
					at = by;
				}
			}
			return best && { b: best, by: at };
		};
		const next =
			soonest(men.filter((m) => m.left > 0)) ??
			(him.met.size === 0 ? soonest(men) : undefined);
		if (next && (him.met.size === 0 || next.by - him.ready < PATIENCE)) {
			return [him, next.b];
		}
		him.left = 0;
	}
};
// (They have met, and are free again then, there.)
export const havingMet = (
	a: Mingler,
	b: Mingler,
	free: readonly [number, number],
	at: readonly [Pt, Pt],
) => {
	a.met.add(b.pid);
	b.met.add(a.pid);
	for (const [i, m] of [a, b].entries()) {
		m.left = Math.max(0, m.left - 1);
		m.ready = free[i]!;
		m.at = at[i]!;
	}
};

// Where two meet: spots over the middle of the floor, and out toward the
// benches as well (but for in front of the table, where the two coaches do:
// see crew.ts), rows of them staggered, eight feet or so apart - each kept
// for the two there till they are through with each other.
const ROWS = [
	{ y: 6.5, dx: [-26, -18, 18, 26] },
	{ y: 13.5, dx: [-22, -14, -6, 6, 14, 22] },
	{ y: 20.5, dx: [-18, -10, -2, 6, 14, 22] },
	{ y: 27.5, dx: [-22, -14, -6, 2, 10, 18] },
	{ y: 34.5, dx: [-10, -2, 6, 14] },
];
export const MEET_SPOTS: readonly Pt[] = ROWS.flatMap(({ y, dx }) =>
	dx.map((x) => ({ x: COURT_W / 2 + x, y })),
);
// Which of them they head for - as near as there is one free
// where they would come across each other, each setting off as he is ready:
// the one free first further toward the other than the other toward him.
export const comeAcross = (a: Mingler, b: Mingler, pace: number): Pt => {
	const d = dist(a.at, b.at);
	if (d < 0.5) {
		return a.at;
	}
	const ahead = ((b.ready - a.ready) / 1000) * pace;
	const u = Math.min(1, Math.max(0, (d + ahead) / 2 / d));
	return {
		x: a.at.x + (b.at.x - a.at.x) * u,
		y: a.at.y + (b.at.y - a.at.y) * u,
	};
};

// What the two of them do: the first man he sees most often pulled into a
// hug, later ones a hand - and now and then a word after it (`word`, ms).
export type Greeting = {
	style: "dap" | "dapPat" | "dapHug";
	word: number;
};
export const greetingOf = (a: Mingler, b: Mingler, seed: number): Greeting => {
	const first = a.met.size === 0 || b.met.size === 0;
	const u = hash01(a.pid * 13 + b.pid, 7121 + seed);
	const style =
		u < (first ? 0.45 : 0.25)
			? "dapHug"
			: u < (first ? 0.75 : 0.6)
				? "dapPat"
				: "dap";
	const w = hash01(b.pid * 19 + a.pid, 911 + seed);
	return {
		style,
		// (Not out of a hug: they are too near each other to talk.)
		word: style === "dapHug" || w > 0.6 ? 0 : 1400 + w * 4000,
	};
};

// After the game, dapping a man up: the two stand this far
// apart (feet, middle to middle, the way they face) and this far over to
// each one's right of the other - each one's right hand where the other's
// is, gripped.
export const [DAP_APART, DAP_SIDE] = sameEverywhere(() => {
	const sk = skeleton(bodyOf(), poseAt("dap", 0.5));
	return [2 * sk.armR.end.f, -2 * sk.armR.end.s];
});
// (Pulled into a hug, nearer - see HUG_APART.)
export const DAP_MS = 800;

// How the two of them stand to each other at a spot, `apart` the way they
// face and `aside` over to each one's right of the other: as they come at it
// from where they are - or, that having one of them walk through the other to
// his side of it (both coming at it the same way), across that, or the other
// way round: the shortest walks with neither through the other. (`u`: the
// way the first of them faces.)
const CLEAR = 1.4;
export const stoodTo = (
	from: Pt,
	other: Pt,
	at: Pt,
	apart: number,
	aside: number,
): { A: Pt; B: Pt; u: Pt } => {
	const d = dist(from, other);
	const u0 =
		d > 0.5
			? { x: (other.x - from.x) / d, y: (other.y - from.y) / d }
			: { x: 1, y: 0 };
	const pair = (v: Pt): [Pt, Pt] => {
		// (His right, facing v - see bodyPoint.)
		const q = { x: -v.y, y: v.x };
		const x = (v.x * apart + q.x * aside) / 2;
		const y = (v.y * apart + q.y * aside) / 2;
		return [
			{ x: at.x - x, y: at.y - y },
			{ x: at.x + x, y: at.y + y },
		];
	};
	const through = (a: Pt, b: Pt, by: Pt) => {
		const L2 = (b.x - a.x) ** 2 + (b.y - a.y) ** 2;
		const f =
			L2 > 1e-6
				? Math.max(
						0,
						Math.min(
							1,
							((by.x - a.x) * (b.x - a.x) + (by.y - a.y) * (b.y - a.y)) / L2,
						),
					)
				: 0;
		return (
			dist(by, { x: a.x + (b.x - a.x) * f, y: a.y + (b.y - a.y) * f }) < CLEAR
		);
	};
	let best = { A: at, B: at, u: u0 };
	let least = Infinity;
	for (const u of [
		u0,
		{ x: -u0.y, y: u0.x },
		{ x: u0.y, y: -u0.x },
		{ x: -u0.x, y: -u0.y },
	]) {
		const [A, B] = pair(u);
		const cost =
			dist(from, A) +
			dist(other, B) +
			(through(from, A, B) || through(other, B, A) ? 100 : 0);
		if (cost < least - 1e-6) {
			least = cost;
			best = { A, B, u };
		}
	}
	return best;
};
