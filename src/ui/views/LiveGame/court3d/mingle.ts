import { COURT_W, dist, type Pt, type Side } from "./geometry.ts";
import {
	type AnimName,
	bodyOf,
	HUG_APART,
	HUG_MS,
	HUG_SIDE,
	poseAt,
	skeleton,
} from "./poses.ts";
import { sameEverywhere } from "./sameMath.ts";
import { hash01 } from "./stepper.ts";

// THE TWO TEAMS TOGETHER AFTER A GAME, the NBA's way - no line. Every man
// there, the bench as well as the five on the floor, makes his way out onto
// it, sees to a man or two of his own - hands slapped, an arm round him - and
// comes across one of the other team, then another - a hand, a hand and a
// pat, a hug, a word - and, done, drifts off to the locker room in his own
// time. (How many of each he means to see: see gameEnd.ts.) Who meets whom comes out of where they all are and when each is free:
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

// One of them: when he is free next, and from where; how many of his own and
// of theirs he means to see yet, and whom he has.
export type Mingler = {
	pid: number;
	team: Side;
	ready: number;
	at: Pt;
	own: number;
	left: number;
	met: Set<number>;
};

// He'll hang about for a man this long (ms) - or, having seen one of theirs
// already, calls it a night.
const PATIENCE = 3500;
// Not always the very nearest: another as good as this much sooner (ms).
const LIKES = 900;
// His own first: one of theirs only if he is right there, this much sooner
// (ms).
const OWN_FIRST = 1500;

// The next two to meet, the first free man left first; none, all of them
// done. (Anybody who means to see one of theirs does, a man through with it
// all gone back to if need be.)
export const nextPair = (
	men: readonly Mingler[],
	pace: number,
	seed: number,
): readonly [Mingler, Mingler] | undefined => {
	for (;;) {
		let a: Mingler | undefined;
		for (const m of men) {
			if (m.own + m.left > 0 && (!a || m.ready < a.ready)) {
				a = m;
			}
		}
		if (!a) {
			return undefined;
		}
		const him = a;
		const soonest = (of: (b: Mingler, own: boolean) => boolean) => {
			let best: Mingler | undefined;
			let least = Infinity;
			let at = 0;
			for (const b of men) {
				const own = b.team === him.team;
				if (b === him || him.met.has(b.pid) || !of(b, own)) {
					continue;
				}
				const go = (dist(him.at, b.at) / pace) * 1000;
				const by = Math.max((him.ready + b.ready + go) / 2, him.ready, b.ready);
				const cost =
					by +
					hash01(him.pid * 31 + b.pid, seed) * LIKES +
					(!own && him.own > 0 ? OWN_FIRST : 0);
				if (cost < least) {
					least = cost;
					best = b;
					at = by;
				}
			}
			return best && { b: best, by: at };
		};
		// (One of theirs to see, and he has seen none yet.)
		const owes =
			him.left > 0 &&
			!men.some((b) => b.team !== him.team && him.met.has(b.pid));
		const next =
			soonest((b, own) =>
				own ? him.own > 0 && b.own > 0 : him.left > 0 && b.left > 0,
			) ?? (owes ? soonest((_, own) => !own) : undefined);
		if (
			next &&
			(owes || him.met.size === 0 || next.by - him.ready < PATIENCE)
		) {
			return [him, next.b];
		}
		him.own = 0;
		// (Through with his own - or none of them about - there may be one of
		// theirs yet.)
		if (!next || next.b.team !== him.team) {
			him.left = 0;
		}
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
	const own = a.team === b.team;
	for (const [i, m] of [a, b].entries()) {
		if (own) {
			m.own = Math.max(0, m.own - 1);
		} else {
			m.left = Math.max(0, m.left - 1);
		}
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
// hug, later ones a hand - and now and then a word after it (`word`, ms). One
// of his own: more often than not hands slapped, and on.
export type Greeting = {
	style: "dap" | "dapPat" | "dapHug" | "lowFive" | "highFive";
	word: number;
};
const OWN_WAYS: readonly (readonly [Greeting["style"], number, number])[] = [
	// (Won; lost.)
	["lowFive", 0.36, 0.42],
	["highFive", 0.18, 0],
	["dap", 0.14, 0.2],
	["dapPat", 0.12, 0.24],
	["dapHug", 0.2, 0.14],
];
const OWN_WORD = 0.16;
export const greetingOf = (
	a: Mingler,
	b: Mingler,
	seed: number,
	won = true,
): Greeting => {
	const u = hash01(a.pid * 13 + b.pid, 7121 + seed);
	const w = hash01(b.pid * 19 + a.pid, 911 + seed);
	if (a.team === b.team) {
		let at = u;
		const [style] =
			OWN_WAYS.find((way) => (at -= way[won ? 1 : 2]) < 0) ?? OWN_WAYS[0]!;
		return {
			style,
			word: style === "dapHug" || w > OWN_WORD ? 0 : 900 + w * 6000,
		};
	}
	const first = a.met.size === 0 || b.met.size === 0;
	const style =
		u < (first ? 0.45 : 0.25)
			? "dapHug"
			: u < (first ? 0.75 : 0.6)
				? "dapPat"
				: "dap";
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
// Hands slapped, low or high: the same, for that.
const handsAt = (anim: AnimName) =>
	sameEverywhere(() => {
		const sk = skeleton(bodyOf(), poseAt(anim, 0.5));
		return [2 * sk.armR.end.f, -2 * sk.armR.end.s] as const;
	});
const FIVES = { lowFive: handsAt("lowFive"), highFive: handsAt("highFive") };
const FIVE_MS = 560;
// How far apart they stand for it, over to each one's right, and how long it
// takes them.
export const standsFor = (
	style: Greeting["style"],
): { apart: number; aside: number; ms: number } =>
	style === "dapHug"
		? { apart: HUG_APART, aside: HUG_SIDE, ms: HUG_MS }
		: style === "lowFive" || style === "highFive"
			? { apart: FIVES[style][0], aside: FIVES[style][1], ms: FIVE_MS }
			: { apart: DAP_APART, aside: DAP_SIDE, ms: DAP_MS };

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
