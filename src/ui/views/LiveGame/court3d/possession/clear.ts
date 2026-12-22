// UP THE FLOOR CLEAR OF THE BALL (see README.md, "Clear of the ball").
//
// Real men give the man bringing it up room: with him more than 32 ft
// from the rim he goes at, a teammate is within 5 ft of him 7.6% of the
// time over 4 games of tracking, and right alongside him for a second or
// more about once in fifteen minutes with the ball. The play lays each
// man's run up the floor on its own, to his lane and his spot, and a man
// who sets off behind the ball (the man who threw it in, the rebounder
// who threw the outlet) or level with it, faster than it is dribbled, went
// by the man with it at his shoulder, or up the floor at his heels: within
// 5 ft 10.5% of the time, alongside him six times as often as real.
//
// So each such run is bent round him: out wide of the man with it as he
// goes by (CLEAR off him, as far as a bend no sharper than TURN_MOST
// takes him), on the side he is already on (or, right behind him, the side
// his spot is), and back onto his way after - the same time to get there.
// Only a run going the ball's way, and only out in the middle of it; not
// out into another of his side; and a man the ball is going to, coming
// for it, is left as he is.
//
// (The new sim only: called on the play's runs once they are laid on
// through the catches and throws, before they are stepped.)

import type { BallSeg, Move, Track } from "../director.ts";
import { COURT_H, rimX } from "../geometry.ts";
import { alongShape, runShape } from "../motion.ts";

// The man with it at least this far (feet) from the rim he goes at:
// bringing it up, not in the half court.
const UP_FROM = 32;
// Kept this far off him (feet, middle to middle) - and bent out no more
// than this (feet) at the most: further, and the run is better left be.
const CLEAR = 12;
const OUT_MOST = 14;
// Bent no sharper than this at the bend (radians): round him, not a
// zigzag.
const TURN_MOST = (45 * Math.PI) / 180;
// Runs this short (feet) are a step, not a run up the floor - and only
// the middle of one is bent (not this much of it, either end). Only a run
// going the ball's way, within this (cosine): across in front of it or
// behind it, he is soon by.
const RUN_LEAST = 8;
const BEND_FROM = 0.15;
const SAME_WAY = 0.5;
// How finely each run is looked along (ms), and how many goes at it.
const LOOK_MS = 100;
const ROUNDS = 3;
// The ball thrown to him this soon (ms) after his run is over: he is
// coming for it.
const COMING_MS = 1500;
// Kept in from the sidelines (feet) - and bent no nearer than this
// (feet) to another of his side.
const SIDE_IN = 3;
const MATE_APART = 6;
const RUNS = new Set(["run", "jog", "sprint", "walk"]);

type P = { x: number; y: number };

// Where a run has him u of the way through its time: getting going and
// pulling up as the evaluator has him (see motion.ts). (Worked out once a
// run, again if its time, its paces or its length change: a director puts
// back what he laid - see its joinAfter.)
type Shape = {
	T: number;
	v0: number;
	v1: number;
	L: number;
	r: ReturnType<typeof runShape>;
};
const shapes = new WeakMap<Move, Shape>();
const onMove = (m: Move, t: number): P => {
	const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
	if (L < 1e-6 || m.t1 <= m.t0) {
		return { ...m.to };
	}
	const P = { x: 0, y: 0 };
	onMoveTo(m, t, P);
	return P;
};
// (The same, written into `out`: nothing made - looked at every LOOK_MS
// of every run of the side's.)
const onMoveTo = (m: Move, t: number, out: P): void => {
	const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
	if (L < 1e-6 || m.t1 <= m.t0) {
		out.x = m.to.x;
		out.y = m.to.y;
		return;
	}
	const T = m.t1 - m.t0;
	const v0 = m.v0 ?? 0;
	const v1 = m.v1 ?? 0;
	let got = shapes.get(m);
	if (!got || got.T !== T || got.v0 !== v0 || got.v1 !== v1 || got.L !== L) {
		got = { T, v0, v1, L, r: runShape(L, T / 1000, v0, v1) };
		shapes.set(m, got);
	}
	const { r } = got;
	const u = Math.min(1, Math.max(0, (t - m.t0) / T));
	const s = alongShape(r, u * r.T) / L;
	out.x = m.from.x + (m.to.x - m.from.x) * s;
	out.y = m.from.y + (m.to.y - m.from.y) * s;
};
const spotOf = (tr: Track, t: number): P => {
	const P = { x: 0, y: 0 };
	spotTo(tr, t, P);
	return P;
};
// (The same, written into `out`.)
const spotTo = (tr: Track, t: number, out: P): void => {
	let at: P = tr.start;
	for (const m of tr.moves) {
		if (m.t0 > t) {
			break;
		}
		if (t < m.t1) {
			onMoveTo(m, t, out);
			return;
		}
		at = m.to;
	}
	out.x = at.x;
	out.y = at.y;
};
// (Whether any of `list` is in [a, b].)
const anyIn = (list: readonly number[] | undefined, a: number, b: number) => {
	if (list !== undefined) {
		for (const t of list) {
			if (t >= a && t <= b) {
				return true;
			}
		}
	}
	return false;
};

// Who has it from when to when, bringing it up.
type Up = { pid: number; t0: number; t1: number };
const bringing = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
): Up[] => {
	const out: Up[] = [];
	for (let k = 0; k < ball.length; k++) {
		const s = ball[k]!;
		if (s.kind !== "hold") {
			continue;
		}
		const tr = tracks.get(s.pid);
		const t1 = ball[k + 1]?.t0 ?? s.t0;
		if (!tr || t1 - s.t0 < 500) {
			continue;
		}
		const rx = rimX(tr.team);
		// (Of the time he has it, the stretch far enough out.)
		let a: number | undefined;
		for (let t = s.t0; t <= t1; t += LOOK_MS) {
			const B = spotOf(tr, t);
			const far = Math.hypot(B.x - rx, B.y - COURT_H / 2) > UP_FROM;
			if (far && a === undefined) {
				a = t;
			}
			if ((!far || t + LOOK_MS > t1) && a !== undefined) {
				if (t - a >= 500) {
					out.push({ pid: s.pid, t0: a, t1: t });
				}
				a = undefined;
			}
		}
	}
	return out;
};

// Bends every run that goes by the man bringing it up too near him. How
// many it bent.
export const clearOfTheBall = (
	tracks: ReadonlyMap<number, Track>,
	ball: readonly BallSeg[],
	spacing?: Set<Move>,
): number => {
	let bent = 0;
	const ups = bringing(tracks, ball);
	// When the ball is thrown to each man.
	const thrownTo = new Map<number, number[]>();
	for (const s of ball) {
		if (s.kind === "fly" && "pid" in s.to) {
			const list = thrownTo.get(s.to.pid) ?? [];
			list.push(s.t0);
			thrownTo.set(s.to.pid, list);
		}
	}
	// (Where each is, each look, written here: nothing made for it.)
	const runP: P = { x: 0, y: 0 };
	const upP: P = { x: 0, y: 0 };
	const upP1: P = { x: 0, y: 0 };
	const upP2: P = { x: 0, y: 0 };
	for (const up of ups) {
		const H = tracks.get(up.pid)!;
		for (const tr of tracks.values()) {
			if (tr.pid === up.pid || tr.team !== H.team || tr.pid < 0) {
				continue;
			}
			const thrown = thrownTo.get(tr.pid);
			for (let round = 0; round < ROUNDS; round++) {
				let worst: { k: number; t: number; d: number; M: P; B: P } | undefined;
				for (let k = 0; k < tr.moves.length; k++) {
					const m = tr.moves[k]!;
					if (m.t1 <= up.t0 || m.t0 >= up.t1) {
						continue;
					}
					const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
					if (!RUNS.has(m.anim) || m.face !== undefined || L < RUN_LEAST) {
						continue;
					}
					if (anyIn(thrown, m.t0, m.t1 + COMING_MS)) {
						continue;
					}
					const a = Math.max(m.t0, up.t0);
					const b = Math.min(m.t1, up.t1);
					// (He starts out near him - off the same board, say - and
					// goes away: not a run going by him.)
					onMoveTo(m, a, runP);
					spotTo(H, a, upP);
					const d0 = Math.hypot(runP.x - upP.x, runP.y - upP.y);
					const ux = (m.to.x - m.from.x) / L;
					const uy = (m.to.y - m.from.y) / L;
					for (let t = a; t <= b; t += LOOK_MS) {
						onMoveTo(m, t, runP);
						spotTo(H, t, upP);
						const M = runP;
						const B = upP;
						const d = Math.hypot(M.x - B.x, M.y - B.y);
						if (d >= CLEAR || d >= d0 - 0.5 || (worst && d >= worst.d)) {
							continue;
						}
						// (Out in the middle of his run, not setting off or
						// pulling up at his spot.)
						const s = (M.x - m.from.x) * ux + (M.y - m.from.y) * uy;
						if (s < L * BEND_FROM || s > L * (1 - BEND_FROM)) {
							continue;
						}
						// (Going the way the ball goes - up the floor with it,
						// not across in front of it or behind it.)
						const B1 = upP1;
						const B2 = upP2;
						spotTo(H, t - 200, B1);
						spotTo(H, t + 200, B2);
						let bx = B2.x - B1.x;
						let by = B2.y - B1.y;
						const bl = Math.hypot(bx, by);
						if (bl < 0.8) {
							bx = Math.sign(rimX(H.team) - B.x);
							by = 0;
						} else {
							bx /= bl;
							by /= bl;
						}
						if (ux * bx + uy * by < SAME_WAY) {
							continue;
						}
						worst = { k, t, d, M: { x: M.x, y: M.y }, B: { x: B.x, y: B.y } };
					}
				}
				if (!worst) {
					break;
				}
				const m = tr.moves[worst.k]!;
				const L = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
				const ux = (m.to.x - m.from.x) / L;
				const uy = (m.to.y - m.from.y) / L;
				// Across his way: which side of the man with it he is, and how
				// far along it from him.
				const nx = -uy;
				const ny = ux;
				const rx = worst.M.x - worst.B.x;
				const ry = worst.M.y - worst.B.y;
				const along = rx * ux + ry * uy;
				const across = rx * nx + ry * ny;
				let side = Math.sign(across);
				if (Math.abs(across) < 1) {
					// (Right behind or in front of him: out the side his spot
					// is, or the middle of the floor's.)
					const toward = (m.to.x - worst.B.x) * nx + (m.to.y - worst.B.y) * ny;
					side =
						Math.abs(toward) > 2
							? Math.sign(toward)
							: Math.sign((COURT_H / 2 - worst.B.y) * ny || 1);
				}
				const want = Math.sqrt(Math.max(0, CLEAR * CLEAR - along * along));
				let out = side * want - across;
				if (Math.abs(out) > OUT_MOST) {
					break;
				}
				// No sharper a turn at the bend than TURN_MOST: as far out as
				// that lets him, if not all the way.
				const s1 = (worst.M.x - m.from.x) * ux + (worst.M.y - m.from.y) * uy;
				const s2 = L - s1;
				const turnOf = (o: number) => Math.atan(o / s1) + Math.atan(o / s2);
				if (turnOf(Math.abs(out)) > TURN_MOST) {
					let lo = 0;
					let hi = Math.abs(out);
					for (let i = 0; i < 20; i++) {
						const mid = (lo + hi) / 2;
						if (turnOf(mid) > TURN_MOST) {
							hi = mid;
						} else {
							lo = mid;
						}
					}
					out = Math.sign(out) * lo;
				}
				if (Math.abs(out) < 0.5) {
					break;
				}
				const W = {
					x: worst.M.x + nx * out,
					y: Math.min(
						COURT_H - SIDE_IN,
						Math.max(SIDE_IN, worst.M.y + ny * out),
					),
				};
				const d1 = Math.hypot(W.x - m.from.x, W.y - m.from.y);
				const d2 = Math.hypot(m.to.x - W.x, m.to.y - W.y);
				const tm = m.t0 + (m.t1 - m.t0) * (d1 / Math.max(1e-6, d1 + d2));
				const first: Move = { ...m, t1: tm, to: W };
				delete first.v1;
				const second: Move = { ...m, t0: tm, from: { ...W } };
				delete second.v0;
				// (Not out into another of his side's way instead.)
				const others = [...tracks.values()].filter(
					(o) => o !== tr && o !== H && o.team === tr.team && o.pid >= 0,
				);
				const closest = (path: (t: number) => P) => {
					let d = Infinity;
					for (const o of others) {
						for (let t = m.t0; t <= m.t1; t += LOOK_MS) {
							const M = path(t);
							const Q = spotOf(o, t);
							d = Math.min(d, Math.hypot(M.x - Q.x, M.y - Q.y));
						}
					}
					return d;
				};
				const was = closest((t) => onMove(m, t));
				const now = closest((t) => onMove(t < tm ? first : second, t));
				if (now < MATE_APART && now < was - 0.5) {
					break;
				}
				tr.moves.splice(worst.k, 1, first, second);
				if (spacing?.has(m)) {
					spacing.delete(m);
					spacing.add(first);
					spacing.add(second);
				}
				bent += 1;
			}
		}
	}
	return bent;
};
