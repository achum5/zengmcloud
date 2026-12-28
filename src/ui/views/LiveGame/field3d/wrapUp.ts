import type { Leg, Part } from "./director.ts";
import { dist, type Pt } from "./geometry.ts";
import type { Move } from "./poses.ts";

// BROUGHT DOWN BY SOMEBODY WHO HAS HOLD OF HIM. action.ts sends the man who
// makes a tackle to him as he goes down, and lays him out beside him. The
// NFL's (1,167 tackles, every man ten times a second) get to him well before
// that: within a yard of him half a second before he goes, one in four of them
// more than a second - on him the whole way from there, round to his side or
// his back as he drags them on, slower and slower - and the two of them go
// down as one.
//
// So once everybody is where he is to be, and when, whoever brings a man down
// is on him sooner: bent off his own way onto the man's as early as his legs
// can get him there, held there against him as he runs on, and down with him
// against his hips. (His arms are put round him as the two of them are drawn:
// see gridironContact.ts.)
//
// The new 3D only (see FieldInput.nfl).

export type Hold = {
	// Who is brought down, by whom.
	of: number;
	by: number;
	// From when the man who does it can be on his way to him.
	from: number;
};

// HOW LONG HE HAS HOLD OF HIM, seconds, before the two of them go down: the
// NFL's, a quarter of them under the second of these, three quarters under
// the fourth - no longer than his legs can have him there.
const HELD_AT = [0, 0.25, 0.5, 0.75, 0.9, 1] as const;
const HELD_S = [0.15, 0.35, 0.6, 1.1, 1.7, 2.2] as const;
// (And tried this much shorter, seconds, until they can - this short, it is
// left as it was.)
const LESS_S = 0.06;
const LEAST_S = 0.1;
// Against him: hips to hips, his shoulder in him (feet) - and down on the
// turf, his head and arms across him (feet, from the middle of him).
const AGAINST_FT = 1.95;
const LANDS_FT = 2.2;
// (Which is this far down from his hips, feet, on his front: his thighs.)
const THIGHS_FT = 0.35;
// Over onto his way from his own, over so long (ms): the first of these that
// he can do - once he can know to (see Hold.from).
const BENDS_MS = [900, 1300, 1800, 2400, 3200, 650, 450] as const;
// (Into him at the end of it, not pulled up beside him: he goes on closing on
// him till he hits him, and the hit takes that out of him.)
const into = (x: number) => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (2 - u);
};
// (Giving with it as he is met, over so long before, ms: broken down for the
// hit, not run flat out into a wall - the first of these he can do.)
const GIVES_MS = [380, 260] as const;
// (Every way of it, the easiest first.)
const BENDS = GIVES_MS.flatMap((over) =>
	BENDS_MS.map((bend) => [bend, over] as const),
);
// What he can do: this much quicker than he was going at his quickest just
// before (or this quick, feet a second, whatever he was going), and so hard
// (feet a second each second) - or a little harder than he was as it was.
const QUICKER = 1.12;
const QUICK_LEAST = 19;
const QUICK_MOST = 31;
const HARD = 34;
const HARDER = 1.2;
// (In the hit itself, as he is met.)
const HIT = 72;
const BEFORE_MS = 1500;
// Round him as he is dragged on - to his side or behind him, no nearer the
// front of him than the first of these and no further round than the second
// (radians, off the way he goes) - no quicker than this (radians a second).
const ROUND = [1.75, 2.75] as const;
const ROUND_RATE = 2.6;
// (Met, coming at him from no further round than the first of these from the
// way he goes; run down, from further than the second.)
const MET_AT = [1.3, 2.2] as const;
// (Two of them on him, this far round him from each other, radians; and down
// this far apart, feet.)
const SHARE = 1.4;
const LANDS_APART_FT = 2;
// (On the turf: beside him.)
const BESIDE = [1.1, 1.95] as const;
// (Nobody else as near him as this on the way, feet, who was not before.)
const CLEAR_FT = 1.7;
const STEP_MS = 50;
const PIECE_MS = 100;
// Off his feet at him no quicker than this (feet a second).
const LEAPS_FPS = 27;
// (Back onto his own way after it: this much of it, feet a second, and this
// share of what he goes.)
const BACK_FPS = 2;
const BACK_SHARE = 0.3;
// His arms still round him on the turf this long (ms).
const LET_GO_MS = 450;
// A dive, already leant into him: from this far through it.
const DOWN_WITH: [number, number] = [0.28, 1];
// (Dragged on faster than this, feet a second, he runs with him.)
const RUNS_FPS = 9.5;

const FALLS = new Set<Move>(["tackled", "tackledBack"]);
const FREE_TO = new Set<Move>([
	"walk",
	"jog",
	"run",
	"sprint",
	"shuffle",
	"back",
	"stand",
	"backerReady",
	"cornerStance",
	"safetyReady",
]);

const clamp = (x: number, a: number, b: number) => Math.min(b, Math.max(a, x));
const off = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));
const between = (
	u: number,
	at: readonly number[],
	is: readonly number[],
): number => {
	const k = Math.max(
		1,
		at.findIndex((a) => a >= u),
	);
	const w = (u - at[k - 1]!) / (at[k]! - at[k - 1]!);
	return is[k - 1]! + (is[k]! - is[k - 1]!) * w;
};
const placed = (legs: Leg[], t: number): Pt => {
	const l = legs.findLast((x) => x.t0 <= t) ?? legs[0]!;
	const u = l.t1 > l.t0 ? clamp((t - l.t0) / (l.t1 - l.t0), 0, 1) : 1;
	return {
		x: l.from.x + (l.to.x - l.from.x) * u,
		y: l.from.y + (l.to.y - l.from.y) * u,
	};
};
const gaitAt = (fps: number): Move =>
	fps < 6 ? "walk" : fps < 11 ? "jog" : fps < 20 ? "run" : "sprint";

export const wrapUp = (parts: Part[], holds: Hold[], r: () => number) => {
	const partOf = new Map(parts.map((p) => [p.pid, p]));
	// (Who has hold of him already, and where they are to be down.)
	const held = new Map<number, { p: Part; a: number; lands: Pt }[]>();
	for (const h of holds) {
		// (Its own count, whether it comes to anything or not.)
		const wants = between(r(), HELD_AT, HELD_S);
		const him = partOf.get(h.of);
		const me = partOf.get(h.by);
		const fall = him?.legs.findLast((l) => FALLS.has(l.move));
		if (!him || !me || !fall) {
			continue;
		}
		const T = fall.t0;
		const others = held.get(h.of) ?? [];
		const k = me.legs.findIndex(
			(l) => l.move === "dive" && l.t1 > T && l.t0 < T + 300,
		);
		if (k < 1) {
			continue;
		}
		const mine = me.legs;
		const at = (t: number) => placed(mine, t);
		const his = (t: number) => placed(him.legs, t);
		// The way he goes, as he goes down.
		const goes = (() => {
			const a = his(T - 250);
			const b = his(T + 150);
			return dist(a, b) > 0.3
				? Math.atan2(b.y - a.y, b.x - a.x)
				: (fall.yaw ?? 0);
		})();
		// (Free to come at him from: off his last block, or act, before it.)
		let free = Math.max(mine[0]!.t0, h.from);
		for (const l of mine.slice(0, k)) {
			if (!FREE_TO.has(l.move) || l.arms || l.turn) {
				free = l.t1;
			}
		}
		const quick = (p: (t: number) => Pt, t: number) =>
			(dist(p(t - STEP_MS), p(t + STEP_MS)) * 1000) / (2 * STEP_MS);
		const hard = (p: (t: number) => Pt, t: number) => {
			const a = p(t - 2 * STEP_MS);
			const b = p(t);
			const c = p(t + 2 * STEP_MS);
			return (
				Math.hypot(a.x + c.x - 2 * b.x, a.y + c.y - 2 * b.y) /
				((2 * STEP_MS) / 1000) ** 2
			);
		};
		// Where he is on him from `tc`: from where he comes at him, round to
		// his side or his back as he goes.
		const heldFrom = (tc: number) => {
			const c = his(tc);
			const p = at(tc);
			const a0 = off(Math.atan2(p.y - c.y, p.x - c.x) - goes);
			const side = a0 < 0 ? -1 : 1;
			// (Not where another man has hold of him: round the other side.)
			const own = side * clamp(Math.abs(a0), ...ROUND);
			const a1 =
				[own, -own].find((a) =>
					others.every((o) => Math.abs(off(goes + a - o.a)) >= SHARE),
				) ?? own;
			return (t: number) => {
				const turn = clamp(
					a1 - a0,
					(-ROUND_RATE * Math.max(0, t - tc)) / 1000,
					(ROUND_RATE * Math.max(0, t - tc)) / 1000,
				);
				return goes + a0 + turn;
			};
		};
		let found:
			| { ts: number; tc: number; way: (t: number) => Pt; a: number }
			| undefined;
		for (let w = wants; w >= LEAST_S && !found; w -= LESS_S) {
			const tc = T - w * 1000;
			const turned = heldFrom(tc);
			const on = (t: number): Pt => {
				const c = his(t);
				const a = turned(t);
				return {
					x: c.x + Math.cos(a) * AGAINST_FT,
					y: c.y + Math.sin(a) * AGAINST_FT,
				};
			};
			// (In front of him, at the spot he will be met at - not on back ahead
			// of him before he gets there; behind him, on after him.)
			const met = on(tc);
			const c0 = his(tc);
			const a0 = Math.abs(off(Math.atan2(met.y - c0.y, met.x - c0.x) - goes));
			const after = clamp((a0 - MET_AT[0]) / (MET_AT[1] - MET_AT[0]), 0, 1);
			const to = (t: number, over: number): Pt => {
				if (t >= tc) {
					return on(t);
				}
				const c = his(t);
				const gives = clamp(1 - (tc - t) / over, 0, 1);
				const with_ = after + (1 - after) * gives * gives * (3 - 2 * gives);
				return {
					x: met.x + (c.x - c0.x) * with_,
					y: met.y + (c.y - c0.y) * with_,
				};
			};
			for (const [bend, over] of BENDS) {
				const ts = tc - bend;
				if (ts < free) {
					continue;
				}
				const way = (t: number): Pt => {
					const u = into((t - ts) / bend);
					if (u <= 0) {
						return at(t);
					}
					const b = to(t, over);
					if (u >= 1) {
						return b;
					}
					const a = at(t);
					return { x: a.x + (b.x - a.x) * u, y: a.y + (b.y - a.y) * u };
				};
				let top = QUICK_LEAST;
				let most = HARD;
				for (let t = ts - BEFORE_MS; t <= tc; t += STEP_MS) {
					if (t > mine[0]!.t0) {
						top = Math.max(top, quick(at, t) * QUICKER);
						most = Math.max(most, Math.min(60, hard(at, t) * HARDER));
					}
				}
				top = Math.min(top, QUICK_MOST);
				let can = true;
				for (let t = ts; t < T - STEP_MS && can; t += STEP_MS) {
					can =
						quick(way, t) <= top &&
						others.every(
							(o) => dist(way(t), placed(o.p.legs, t)) >= CLEAR_FT,
						) &&
						(t > tc ||
							(hard(way, t) <= (t > tc - over ? Math.max(most, HIT) : most) &&
								parts.every((o) => {
									if (o === me || o === him) {
										return true;
									}
									const q = placed(o.legs, t);
									const d = dist(way(t), q);
									return d >= CLEAR_FT || d >= dist(at(t), q) - 0.05;
								})));
				}
				if (can) {
					found = { ts, tc, way, a: turned(T) };
					break;
				}
			}
		}
		const dive = mine[k]!;
		// (Not there in time to have hold of him before he goes: off his feet
		// at him from where he was, his arms round him as he gets to him.)
		const a = found
			? found.a
			: Math.atan2(at(T).y - his(T).y, at(T).x - his(T).x);
		// Down with him, across his thighs.
		const lies = (fall.yaw ?? goes) + (fall.turn ?? 0);
		const a0 = off(a - lies);
		const beside = lies + Math.sign(a0 || 1) * clamp(Math.abs(a0), ...BESIDE);
		const back = fall.move === "tackledBack" ? 1 : -1;
		const landing = (a: number): Pt => ({
			x: fall.to.x + Math.cos(lies) * THIGHS_FT * back + Math.cos(a) * LANDS_FT,
			y: fall.to.y + Math.sin(lies) * THIGHS_FT * back + Math.sin(a) * LANDS_FT,
		});
		// (On the other side of him, if another man is down on this one.)
		const lands = landing(
			[beside, 2 * lies - beside].find((a) =>
				others.every((o) => dist(landing(a), o.lands) >= LANDS_APART_FT),
			) ?? beside,
		);
		// (Down when he is, or as he was.)
		const downAt = found ? fall.t1 : Math.max(fall.t1, dive.t1);
		if (
			!found &&
			dist(dive.from, lands) > (LEAPS_FPS * (downAt - dive.t0)) / 1000
		) {
			continue;
		}
		held.set(h.of, [...others, { p: me, a, lands }]);
		const kept = mine.slice(0, k);
		const done: Leg[] = [];
		const pieces = (
			way: (t: number) => Pt,
			from: number,
			to: number,
			holding: boolean,
		) => {
			const n = Math.max(1, Math.round((to - from) / PIECE_MS));
			for (let i = 0; i < n; i++) {
				const t0 = from + ((to - from) * i) / n;
				const t1 = from + ((to - from) * (i + 1)) / n;
				const p = way(t0);
				const q = way(t1);
				const c = his(t1);
				const fps = (dist(p, q) * 1000) / Math.max(1, t1 - t0);
				const face = Math.atan2(c.y - q.y, c.x - q.x);
				const goesBy = Math.atan2(q.y - p.y, q.x - p.x);
				const square = Math.abs(off(face - goesBy)) > 1.1;
				done.push({
					t0,
					t1,
					from: p,
					to: q,
					move: holding
						? fps > RUNS_FPS && !square
							? "run"
							: "drive"
						: square
							? fps < 9
								? "shuffle"
								: "drive"
							: gaitAt(fps),
					...(holding || square ? { yaw: face } : {}),
					...(holding ? { on: him.pid } : {}),
				});
			}
		};
		if (found) {
			const { ts, tc, way } = found;
			while (kept.at(-1)!.t0 >= ts) {
				kept.pop();
			}
			const last = kept.at(-1)!;
			if (last.t1 > ts) {
				kept[kept.length - 1] = { ...last, t1: ts, to: at(ts) };
			}
			pieces(way, ts, tc, false);
			pieces(way, tc, T, true);
		}
		const face = Math.atan2(
			fall.to.y + Math.sin(lies) * THIGHS_FT * back - lands.y,
			fall.to.x + Math.cos(lies) * THIGHS_FT * back - lands.x,
		);
		const { arms: _arms, armsSpan: _span, turn: _turn, ...rest } = dive;
		done.push({
			...rest,
			t0: found ? T : dive.t0,
			t1: downAt,
			from: found ? found.way(T) : dive.from,
			to: lands,
			yaw: face,
			...(found ? { span: DOWN_WITH } : {}),
			on: him.pid,
		});
		// On from where he is down: there till he is up, and from there back
		// onto his way, a little of it at a time.
		const after = mine.slice(k + 1).map((l) => ({ ...l }));
		if (after[0]) {
			after[0].t0 = downAt;
		}
		let by = { x: lands.x - dive.to.x, y: lands.y - dive.to.y };
		for (const l of after) {
			const way = dist(l.from, l.to);
			l.from = { x: l.from.x + by.x, y: l.from.y + by.y };
			if (way > 0) {
				const all = Math.hypot(by.x, by.y);
				const less =
					(BACK_FPS * Math.max(0, l.t1 - l.t0)) / 1000 + BACK_SHARE * way;
				const f = all > less ? 1 - less / all : 0;
				by = { x: by.x * f, y: by.y * f };
			} else if (
				l.yaw !== undefined &&
				(l.move === "prone" || l.move === "getUp")
			) {
				l.yaw = face;
			}
			l.to = { x: l.to.x + by.x, y: l.to.y + by.y };
		}
		const down = after[0];
		if (down?.move === "prone" && down.t1 - down.t0 > LET_GO_MS) {
			after.unshift({ ...down, t1: down.t0 + LET_GO_MS, on: him.pid });
			down.t0 += LET_GO_MS;
		}
		mine.splice(0, mine.length, ...kept, ...done, ...after);
	}
};
