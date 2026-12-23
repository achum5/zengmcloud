// DOWN WITH IT, AND NOT STOOD THERE. The man who comes down with a miss goes
// on as he was going: nobody lands on the spot he took it over and stops. In
// the air he keeps all of his way across the floor; from as he is down it
// goes off him slowly, and over a step he picks up a way of his own - out
// from under whoever is on him, out from the rim, or round to where he is
// going to throw it.
//
// SportVU 2015-16, 21 games: 778 defensive rebounders who gave it up off no
// dribble, from as they had it in their hands (the ball under 9 ft) till it
// was gone. Feet from where he had it, T s on:
//   v * k(T, COAST) + w * (T - k(T, TURN)),  k(T, c) = c * (1 - exp(-T / c)),
// v the way he was going (ft/s), w a way of his own: AWAY of the pull of the
// men on him (see below), OUT for each foot he is out from the rim up the
// floor, and his own draw, normal, OWN about that. All of them within 0.34
// ft of it (rms), whatever they did next. They were going 4.1 ft/s at every
// tenth from the catch to the throw. Ours pulled up in a third of a second
// and stood on the spot till the ball was thrown: 0.9 ft/s 0.6 s on.

import { COURT_H, COURT_W, type Pt } from "./geometry.ts";

export const COAST = 0.85;
const TURN = 0.13;
const AWAY = 1.42;
const OUT = 0.19;
const OWN = { x: 2.5, y: 1.7 } as const;
// (The pull of a man of theirs on him: along the way from him, all but the
// foot he is off at most, none from this far off, ft.)
const ON_HIM = 6;
// (No faster a way of his own than theirs, 95th percentile, ft/s.)
const OWN_MOST = 5.5;
// Down on both feet with it he has a step to take and his pivot foot to stay
// on: still with it this long after (s), all of his way goes off him, over
// this long - or he has walked with it.
const HELD_ON = 0.6;
const HELD_COAST = 0.35;
// (And no farther than PIVOT_REACH from where he landed, his pivot foot under
// him: past PIVOT_FREE less and less of his way is left him, never a jump of it.)
const PIVOT_FREE = 0.8;
const PIVOT_REACH = 2.6;
const onPivot = (d: number) => {
	const most = PIVOT_REACH - PIVOT_FREE;
	return d <= PIVOT_FREE
		? 1
		: (PIVOT_FREE + most * (1 - Math.exp((PIVOT_FREE - d) / most))) / d;
};
// (This far inside the lines, ft.)
const IN = 1.5;

const gone = (T: number, c: number) => c * (1 - Math.exp(-T / c));

// A normal draw from two even ones (0 to 1).
const normal = (u: number, v: number): number =>
	Math.sqrt(-2 * Math.log(Math.max(1e-4, u))) * Math.cos(2 * Math.PI * v);

export type OffGlass = {
	// Down on the floor (ms).
	land: number;
	at: (t: number) => Pt;
};

// The way he goes from `p`, where he takes it at `top` (ms) going `v` (ft/s),
// down on the floor at `land`: `foes` where theirs are as he lands, `rim` the
// one it came off, `draws` his own, four even ones.
export const offGlass = (
	p: Pt,
	v: Pt,
	top: number,
	land: number,
	foes: readonly Pt[],
	rim: Pt,
	draws: readonly [number, number, number, number],
): OffGlass => {
	// (Never on over a line: what he has of it, over sooner.)
	const s = (land - top) / 1000;
	const room = (at: number, going: number, end: number) =>
		going > 0 ? end - IN - at : at - IN;
	const kept = (at: number, going: number, end: number) =>
		Math.min(
			1,
			Math.max(0, room(at, going, end)) /
				Math.max(1e-6, Math.abs(going) * (s + COAST)),
		);
	const vx = v.x * kept(p.x, v.x, COURT_W);
	const vy = v.y * kept(p.y, v.y, COURT_H);
	const L = { x: p.x + vx * s, y: p.y + vy * s };
	const out = rim.x < COURT_W / 2 ? 1 : -1;
	const w = {
		x: OUT * (L.x - rim.x) + out * OWN.x * normal(draws[0], draws[1]),
		y: OWN.y * normal(draws[2], draws[3]),
	};
	for (const q of foes) {
		const x = L.x - q.x;
		const y = L.y - q.y;
		const d = Math.hypot(x, y);
		const pull = (AWAY * Math.max(0, 1 - d / ON_HIM)) / (d + 0.5);
		w.x += x * pull;
		w.y += y * pull;
	}
	const wl = Math.hypot(w.x, w.y);
	const k = wl > OWN_MOST ? OWN_MOST / wl : 1;
	w.x *= k;
	w.y *= k;
	// (Nor his own way over one: the other way along it.)
	const long = HELD_ON + HELD_COAST - TURN;
	const turned = (at: number, by: number, end: number) => {
		const to = at + by * long;
		return to < IN || to > end - IN ? -by : by;
	};
	const rest = { x: L.x + vx * COAST, y: L.y + vy * COAST };
	w.x = turned(rest.x, w.x, COURT_W);
	w.y = turned(rest.y, w.y, COURT_H);
	return {
		land,
		at: (t) => {
			if (t <= land) {
				const u = (t - top) / 1000;
				return { x: p.x + vx * u, y: p.y + vy * u };
			}
			const s = (t - land) / 1000;
			const T = s > HELD_ON ? HELD_ON + gone(s - HELD_ON, HELD_COAST) : s;
			const a = gone(T, COAST);
			const b = T - gone(T, TURN);
			const x = vx * a + w.x * b;
			const y = vy * a + w.y * b;
			const on = onPivot(Math.hypot(x, y));
			return { x: L.x + x * on, y: L.y + y * on };
		},
	};
};

// Off up the floor from there, onto the way he is to go (`to`), from `t0`: `off`
// it as he sets off (ft) and going `v` against it (ft/s) - on as he is
// going, and that given back as he goes over `ms`.
export const ontoWay = (
	off: Pt,
	v: Pt,
	t0: number,
	ms: number,
): ((t: number) => Pt) => {
	return (t) => {
		const u = Math.min(1, Math.max(0, (t - t0) / ms));
		const r = (1 - u) * (1 - u);
		const a = r * (1 + 2 * u);
		const b = (r * u * ms) / 1000;
		return { x: off.x * a + v.x * b, y: off.y * a + v.y * b };
	};
};
