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
// both his hands where it is then. Or he goes to the rim with it.)
export type Play = {
	kind: "catch" | "throw" | "board" | "finish";
	t: number;
	// What the game's own man does there, if anything, and whom the ball goes to or
	// comes from, and when it is there.
	act?: Act;
	other: number;
	there: number;
	// When it is on his dribble next - or, thrown, was last: just the other side of so
	// long in both his hands.
	bounced?: number;
	// Up in the air for it: a lob, in his hands on his way up to the rim with it (his
	// leap is that one's) - or tipped back up, off the one hand he has to it.
	up?: "lob" | "tip";
};
export type Plays = ReadonlyMap<number, readonly Play[]>;

// (Thrown in front of him, whichever way. Behind his back or wrapped round a man: a
// move of the game's own.)
const HIS_OWN = /^pass(Behind|(Bounce)?Wrap)$/;
const isHeld = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid && s.style === "hold" && !s.dead;
const actAt = (tr: Track | undefined, t: number, is: RegExp) =>
	tr?.acts.find((a) => a.t0 <= t && a.t1 >= t && is.test(baseOf(a.anim)));
// UP TO THE RIM WITH IT: laid in, or thrown down - off the floor on his way there,
// nobody through him, with the ball in his hands or up for it off a lob.
const LAID = /^(layup|fingerRoll|powerLayup|scoop|reverseLayup|floater)$/;
export const finishes = (a: Act): boolean =>
	!a.flash &&
	!a.quiet &&
	!a.knock &&
	((a.jump !== undefined && LAID.test(a.anim)) ||
		(a.rim !== undefined && a.zKeys !== undefined));
const offLob = (a: Act): boolean =>
	a.lobbed !== undefined || a.thrownUp === true;
// TIPPED BACK UP: up for a ball off the rim, and it is gone off his hand again within
// so long, ms.
const TIPPED = 120;
const tips = (a: Act, s: BallSeg | undefined, gone: number): boolean =>
	a.anim === "rebound" &&
	a.jump !== undefined &&
	!a.quiet &&
	s !== undefined &&
	gone - s.t0 < TIPPED;
// (Those to the rim only as he is taught to go to it.)
const made = [
	new WeakMap<CourtTimeline, Plays>(),
	new WeakMap<CourtTimeline, Plays>(),
] as const;
export const playsOf = (tl: CourtTimeline, rim = false): Plays => {
	const kept = made[rim ? 1 : 0];
	const had = kept.get(tl);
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
	// (What he goes up with it for as the piece `k` ends, if he does.)
	const goesUp = (pid: number, k: number): Act | undefined => {
		const s = tl.ball[k + 1];
		const was = tl.ball[k];
		return rim && isHeld(was, pid) && s?.kind === "fly" && !s.dead
			? tl.tracks
					.get(pid)
					?.acts.find(
						(a) =>
							a.t0 <= s.t0 &&
							a.t1 >= s.t0 &&
							(finishes(a) || tips(a, was, s.t0)),
					)
			: undefined;
	};
	for (const [k, s] of tl.ball.entries()) {
		if (s.kind !== "fly" || s.dead) {
			continue;
		}
		const was = tl.ball[k - 1];
		if (rim && "pid" in s.from) {
			const { pid } = s.from;
			const act = goesUp(pid, k - 1);
			if (act) {
				add(pid, {
					kind: "finish",
					t: s.t0,
					act,
					other: pid,
					there: s.t1,
					...(finishes(act)
						? offLob(act)
							? { up: "lob" as const }
							: {}
						: { up: "tip" as const }),
					...dribbles(pid, k - 1, -1),
				});
				continue;
			}
		}
		if (s.by !== undefined || !("pid" in s.to)) {
			continue;
		}
		const met = goesUp(s.to.pid, k + 1);
		const up =
			met === undefined
				? undefined
				: !finishes(met)
					? ("tip" as const)
					: offLob(met)
						? ("lob" as const)
						: undefined;
		if (met && up) {
			add(s.to.pid, {
				kind: "board",
				t: s.t1,
				act: met,
				other: s.to.pid,
				there: s.t0,
				up,
			});
			if (up === "tip") {
				continue;
			}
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
		const next = tl.ball[k + 1];
		const act = actAt(tl.tracks.get(from), s.t0, /^pass/);
		if (!act) {
			continue;
		}
		if (isHeld(was, from) && !act.jump && !HIS_OWN.test(act.anim)) {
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
			!up &&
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
	kept.set(tl, out);
	return out;
};
const timesOf = (plays: readonly Play[] | undefined, kind: Play["kind"]) =>
	new Set(plays?.filter((p) => p.kind === kind).map((p) => p.t));
export const catchesOf = (plays: readonly Play[] | undefined) =>
	new Set([...timesOf(plays, "catch"), ...timesOf(plays, "board")]);
export const throwsOf = (plays: readonly Play[] | undefined) =>
	new Set([...timesOf(plays, "throw"), ...timesOf(plays, "finish")]);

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
	// (Laid in from there: see mover.ts Reach.)
	laid?: true;
};
export const oneHanded = (p: Place): boolean => !p.both;
const ROW = 6;
// (Tens of degrees, the short way round.)
const round = (d: number) => d - 36 * Math.round(d / 36);
// (How much one is like another: tens of degrees, feet a second, and how high of all
// there are, each worth as much.)
const LIKE_WAY = 2.5;
const LIKE_PACE = 5;
const LIKE_HIGH = 0.1;
// (Over his head: the last third of them, those and no others. On the bounce: the
// lowest.)
const OVER = /^pass(Overhead|Outlet)/;
const LOW = /^passBounce/;
const OVERS = 0.67;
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
	const over = kind === "throw" && act !== undefined && OVER.test(act.anim);
	const low = kind === "throw" && act !== undefined && LOW.test(act.anim);
	const n = film.length / ROW;
	const first = over ? Math.round(n * OVERS) : 0;
	const last = kind === "catch" || over ? n : Math.round(n * OVERS);
	const high = first + (last - first) * any * (low ? 0.5 : 1);
	let best = Infinity;
	let row = 0;
	let turned = 1;
	for (let i = first; i < last; i++) {
		const o = i * ROW;
		for (const side of [1, -1]) {
			const off =
				(round(way - film[o + 4]! * side) / LIKE_WAY) ** 2 +
				((pace - film[o + 5]!) / LIKE_PACE) ** 2 +
				((high - i - 0.5) / n / LIKE_HIGH) ** 2;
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
	const dx = f * cos - s * sin;
	const dy = f * sin + s * cos;
	const far = Math.max(1e-6, Math.hypot(x, y));
	const to = kind === "throw" ? ([x / far, y / far] as const) : undefined;
	return {
		x: me.x,
		y: me.y,
		dx,
		dy,
		...(to ? { way: to } : {}),
		z: film[row + 3]! / 10,
		left: hand === (turned > 0 ? 0 : 1),
		both: hand === 2,
	};
};
