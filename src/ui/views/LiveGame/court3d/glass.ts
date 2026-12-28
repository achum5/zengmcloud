// THE GLASS AFTER A SHOT: how long the nine are on it, a way through the spots a
// man is to be at, and the box-outs, read off where they are. How each goes is
// glassGoes.ts, the shooter's own way afterShot.ts.

import { COURT_H, COURT_W } from "./geometry.ts";

// A make, on their way so till this long after it is at the rim (ms); a miss, till
// it is had, or this long at the most.
export const GLASS_LAST = 600;
export const GLASS_LATEST = 1500;
// A box-out on the glass, read off where they are: a man of theirs this
// near one of the shooter's (feet), nearer the rim than he is, he within
// this of it - so for this long at the least (ms), from this long before it
// gets to the rim (as box-outs are counted against the NBA's: 0.56 a shot as
// it goes up, 0.82 1.5 s on).
export const BOX_NEAR = 4;
export const BOX_IN = 16;
export const BOX_LEAST = 300;
export const BOX_FROM = 900;

// (Never off the floor by more than this inside a line, ft.)
const GLASS_IN = 0.5;
// GOING ON AS HE IS: where what he is going now carries him, ever less (COAST, s).
const COAST = 1.5;
const goingOn = (
	P: { x: number; y: number },
	V: { x: number; y: number },
	ms: number,
): { x: number; y: number } => {
	const s = COAST * (1 - Math.exp(-ms / 1000 / COAST));
	return { x: P.x + V.x * s, y: P.y + V.y * s };
};

// A man's way through those spots (`at`) at those moments (`ts`, ms), going
// V (ft/s) at the first: curved through each at the pace between the ones
// either side of it, not straight from one to the next with a corner at
// each; stood at the last from then on - or on as he was going, ever less of it.
export const smoothWay = (
	ts: readonly number[],
	at: readonly { x: number; y: number }[],
	V: { x: number; y: number },
	goesOn = false,
): ((t: number) => { x: number; y: number }) => {
	const n = ts.length;
	const v = at.map((q, j) => {
		if (j === 0) {
			return { x: V.x / 1000, y: V.y / 1000 };
		}
		const h0 = Math.max(1, ts[j]! - ts[j - 1]!);
		const s0 = { x: (q.x - at[j - 1]!.x) / h0, y: (q.y - at[j - 1]!.y) / h0 };
		if (j === n - 1) {
			return goesOn ? s0 : { x: 0, y: 0 };
		}
		const h1 = Math.max(1, ts[j + 1]! - ts[j]!);
		const s1 = { x: (at[j + 1]!.x - q.x) / h1, y: (at[j + 1]!.y - q.y) / h1 };
		return {
			x: (s0.x * h1 + s1.x * h0) / (h0 + h1),
			y: (s0.y * h1 + s1.y * h0) / (h0 + h1),
		};
	});
	return (t) => {
		if (t <= ts[0]!) {
			return { ...at[0]! };
		}
		for (let j = 1; j < n; j++) {
			if (t <= ts[j]!) {
				const h = Math.max(1, ts[j]! - ts[j - 1]!);
				const f = (t - ts[j - 1]!) / h;
				const f2 = f * f;
				const f3 = f2 * f;
				const a = at[j - 1]!;
				const b = at[j]!;
				const k0 = (f3 - 2 * f2 + f) * h;
				const k1 = (f3 - f2) * h;
				const w = 3 * f2 - 2 * f3;
				return {
					x: a.x + (b.x - a.x) * w + v[j - 1]!.x * k0 + v[j]!.x * k1,
					y: a.y + (b.y - a.y) * w + v[j - 1]!.y * k0 + v[j]!.y * k1,
				};
			}
		}
		if (goesOn) {
			const w = v[n - 1]!;
			const q = goingOn(
				at[n - 1]!,
				{ x: w.x * 1000, y: w.y * 1000 },
				t - ts[n - 1]!,
			);
			return {
				x: Math.min(COURT_W - GLASS_IN, Math.max(GLASS_IN, q.x)),
				y: Math.min(COURT_H - GLASS_IN, Math.max(GLASS_IN, q.y)),
			};
		}
		return { ...at[n - 1]! };
	};
};

// The box-outs on the glass, read off where they are (see BOX_NEAR): each
// of `ds` (theirs) against the man of `os` (the shooter's) he is on, from
// `from` till `till`, looked at every `step` ms - and, one at a time, the
// man he is on fighting him for it.
// (A man at P between the rim and one of the shooter's at Q, on him.)
export const boxesOut = (
	P: { x: number; y: number },
	Q: { x: number; y: number },
	rim: { x: number; y: number },
	near = BOX_NEAR,
): boolean => {
	const q = Math.hypot(Q.x - rim.x, Q.y - rim.y);
	return (
		Math.hypot(P.x - Q.x, P.y - Q.y) < near &&
		q < BOX_IN &&
		Math.hypot(P.x - rim.x, P.y - rim.y) < q
	);
};
export const boxOutsOf = (
	ds: readonly number[],
	os: readonly number[],
	at: (pid: number, t: number) => { x: number; y: number },
	rim: { x: number; y: number },
	from: number,
	till: number,
	step: number,
): {
	boxes: { pid: number; on: number; t0: number; t1: number }[];
	fights: { pid: number; t0: number; t1: number }[];
} => {
	const boxes: { pid: number; on: number; t0: number; t1: number }[] = [];
	for (const d of ds) {
		let run: { on: number; t0: number } | undefined;
		for (let t = from; t <= till + step; t += step) {
			let best: number | undefined;
			if (t <= till) {
				const P = at(d, t);
				let near = BOX_NEAR;
				for (const o of os) {
					const Q = at(o, t);
					if (boxesOut(P, Q, rim, near)) {
						near = Math.hypot(P.x - Q.x, P.y - Q.y);
						best = o;
					}
				}
			}
			if (run && run.on !== best) {
				if (t - run.t0 >= BOX_LEAST) {
					boxes.push({ pid: d, on: run.on, t0: run.t0, t1: t });
				}
				run = undefined;
			}
			if (best !== undefined && !run) {
				run = { on: best, t0: t };
			}
		}
	}
	const fights: { pid: number; t0: number; t1: number }[] = [];
	for (const o of os) {
		let last = -Infinity;
		for (const b of boxes
			.filter((x) => x.on === o)
			.sort((x, y) => x.t0 - y.t0)) {
			const t0 = Math.max(b.t0, last);
			if (b.t1 - t0 >= BOX_LEAST) {
				fights.push({ pid: o, t0, t1: b.t1 });
			}
			last = Math.max(last, b.t1);
		}
	}
	return { boxes, fights };
};
