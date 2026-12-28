import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import { baseOf } from "../poses.ts";
import { hash01 } from "../stepper.ts";
import { CAUGHT, THROWN } from "./handsFilm.ts";

// THE BALL INTO HIS HANDS, AND OUT OF THEM: when a man who moves by himself catches a
// pass or throws one, and where his hands have it then - where real men's do (see
// handsFilm.ts), most like him: a pass going that way off him, he going that quick,
// thrown that way (over his head, on the bounce). What his arms do before and after it
// is his own.

// (Or he takes in a ball nobody threw him, off the rim or loose in the air: up for it,
// both his hands where it is then.)
export type Play = {
	kind: "catch" | "throw" | "board";
	t: number;
	// What the game's own man does there, if anything, and whom the ball goes to or
	// comes from, and when it is there.
	act?: Act;
	other: number;
	there: number;
	// When it is on his dribble next - or, thrown, was last: just the other side of so
	// long in both his hands.
	bounced?: number;
};
export type Plays = ReadonlyMap<number, readonly Play[]>;

// (Thrown in front of him, whichever way. Behind his back or wrapped round a man: a
// move of the game's own.)
const HIS_OWN = /^pass(Behind|(Bounce)?Wrap)$/;
const actAt = (tr: Track | undefined, t: number, is: RegExp) =>
	tr?.acts.find((a) => a.t0 <= t && a.t1 >= t && is.test(baseOf(a.anim)));
const made = new WeakMap<CourtTimeline, Plays>();
export const playsOf = (tl: CourtTimeline): Plays => {
	const had = made.get(tl);
	if (had) {
		return had;
	}
	const out = new Map<number, Play[]>();
	// (From the piece `k` on, or back, while it is in both his hands: when that gives
	// over to a dribble of his.)
	const dribbles = (pid: number, k: number, way: 1 | -1) => {
		const his = (s: BallSeg | undefined) => s?.kind === "hold" && s.pid === pid;
		let i = k;
		let s = tl.ball[i];
		while (s?.kind === "hold" && his(s) && s.style === "hold") {
			i += way;
			s = tl.ball[i];
		}
		return his(s) ? { bounced: tl.ball[way > 0 ? i : i + 1]!.t0 } : {};
	};
	const add = (pid: number, p: Play) => {
		const all = out.get(pid);
		if (all) {
			all.push(p);
		} else {
			out.set(pid, [p]);
		}
	};
	for (const [k, s] of tl.ball.entries()) {
		if (s.kind !== "fly" || s.dead || s.by !== undefined || !("pid" in s.to)) {
			continue;
		}
		if (!("pid" in s.from)) {
			const next = tl.ball[k + 1];
			const act = actAt(tl.tracks.get(s.to.pid), s.t1, /^(board|catch)/);
			if (
				act &&
				next?.kind === "hold" &&
				next.pid === s.to.pid &&
				next.style === "hold" &&
				!next.dead &&
				next.t0 - s.t1 < 1
			) {
				add(s.to.pid, {
					kind: "board",
					t: s.t1,
					act,
					other: s.to.pid,
					there: s.t0,
					...dribbles(s.to.pid, k + 1, 1),
				});
			}
			continue;
		}
		const from = s.from.pid;
		const to = s.to.pid;
		const was = tl.ball[k - 1];
		const next = tl.ball[k + 1];
		const act = actAt(tl.tracks.get(from), s.t0, /^pass/);
		if (!act) {
			continue;
		}
		if (
			was?.kind === "hold" &&
			was.pid === from &&
			was.style === "hold" &&
			!was.dead &&
			!act.jump &&
			!HIS_OWN.test(act.anim)
		) {
			add(from, {
				kind: "throw",
				t: s.t0,
				act,
				other: to,
				there: s.t1,
				...dribbles(from, k - 1, -1),
			});
		}
		const got = actAt(tl.tracks.get(to), s.t1, /^catch/);
		if (
			next?.kind === "hold" &&
			next.pid === to &&
			next.style === "hold" &&
			!next.dead &&
			next.t0 - s.t1 < 1 &&
			!got?.jump
		) {
			add(to, {
				kind: "catch",
				t: s.t1,
				...(got ? { act: got } : {}),
				other: from,
				there: s.t0,
				...dribbles(to, k + 1, 1),
			});
		}
	}
	made.set(tl, out);
	return out;
};
const timesOf = (plays: readonly Play[] | undefined, kind: Play["kind"]) =>
	new Set(plays?.filter((p) => p.kind === kind).map((p) => p.t));
export const catchesOf = (plays: readonly Play[] | undefined) =>
	new Set([...timesOf(plays, "catch"), ...timesOf(plays, "board")]);
export const throwsOf = (plays: readonly Play[] | undefined) =>
	timesOf(plays, "throw");

// Where he has it then: from where he is on the floor (`x`, `y`), so far off that in
// feet of a typical man's body, film's way of the floor (see men.ts), and how high.
// (One of his wrists - the left? - or, in both hands, the middle of them.)
export type Place = {
	x: number;
	y: number;
	dx: number;
	dy: number;
	z: number;
	left: boolean;
	both: boolean;
	// (How high he has to get to it, if it is up in the air: see mover.ts Reach.)
	gets?: number;
	// (Thrown: which way it goes, on the floor.)
	way?: readonly [number, number];
};
export const oneHanded = (p: Place): boolean => !p.both;
const ROW = 6;
// (How much one is like another: tens of degrees, feet a second, and how high of all
// there are, each worth as much.)
const LIKE_WAY = 2.5;
const LIKE_PACE = 5;
const LIKE_HIGH = 0.1;
// (Over his head: the highest third of them. On the bounce: the lowest.)
const OVER = /^pass(Overhead|Outlet)/;
const LOW = /^passBounce/;
const HIGH_FROM = 0.66;
// (It leaves his hands with his arms out after it. A reader of film has them still on
// the way there, they are that quick: so far out over his feet that way at least.)
const OUT_AT_LEAST = 1.7;
export const placeOf = (
	game: {
		spot: (tr: Track, t: number) => { x: number; y: number };
		yaw: (tl: CourtTimeline, tr: Track, t: number) => number;
	},
	tl: CourtTimeline,
	tr: Track,
	{ kind, t, act, other, there }: Play,
): Place => {
	const film = kind === "throw" ? THROWN : CAUGHT;
	const me = game.spot(tr, t);
	const man = tl.tracks.get(other);
	const at = man ? game.spot(man, there) : me;
	const face = -game.yaw(tl, tr, t);
	const cos = Math.cos(face);
	const sin = Math.sin(face);
	// (To his left of the way he faces, tens of degrees. On the floor y goes down.)
	const x = at.x - me.x;
	const y = me.y - at.y;
	const way = (Math.atan2(y * cos - x * sin, x * cos + y * sin) * 18) / Math.PI;
	const [a, b] = [game.spot(tr, t - 100), game.spot(tr, t + 100)];
	const pace = Math.hypot(b.x - a.x, b.y - a.y) * 5;
	const any = hash01(tr.pid * 17 + 5, Math.round(t / 7));
	const high =
		kind === "catch"
			? any
			: act && OVER.test(act.anim)
				? HIGH_FROM + (1 - HIGH_FROM) * any
				: HIGH_FROM * any * (act && LOW.test(act.anim) ? 0.5 : 1);
	const n = film.length / ROW;
	let best = Infinity;
	let row = 0;
	let turned = 1;
	for (let i = 0; i < n; i++) {
		const o = i * ROW;
		for (const side of [1, -1]) {
			const off =
				((way - film[o + 4]! * side) / LIKE_WAY) ** 2 +
				((pace - film[o + 5]!) / LIKE_PACE) ** 2 +
				((high - (i + 0.5) / n) / LIKE_HIGH) ** 2;
			if (off < best) {
				best = off;
				row = o;
				turned = side;
			}
		}
	}
	const hand = film[row]!;
	const f = film[row + 1]! / 10;
	const s = (film[row + 2]! / 10) * turned;
	let dx = f * cos - s * sin;
	let dy = f * sin + s * cos;
	const far = Math.max(1e-6, Math.hypot(x, y));
	const to = kind === "throw" ? ([x / far, y / far] as const) : undefined;
	if (to) {
		const more = Math.max(0, OUT_AT_LEAST - dx * to[0] - dy * to[1]);
		dx += to[0] * more;
		dy += to[1] * more;
	}
	return {
		x: me.x,
		y: me.y,
		dx,
		dy,
		...(to ? { way: to } : {}),
		// (As high as any of them, whichever way it goes.)
		z: film[Math.round(high * (n - 1)) * ROW + 3]! / 10,
		left: hand === (turned > 0 ? 0 : 1),
		both: hand === 2,
	};
};
