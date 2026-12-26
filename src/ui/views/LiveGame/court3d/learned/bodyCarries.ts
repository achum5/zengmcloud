// HIS BODY CARRIES HIM: a push builds up and dies down, over half a second or
// so. It is not one way this tenth and another the next.
//
// The engine asks each man where to every other tenth, and he picks among NBA
// men's moves: every pick starts a little off the way the last one was going.
// So he twitched, there and back within a second, going nowhere with it: the
// man on the ball 3.6 times as much as NBA ones by its power (what of his pace
// comes and goes in .5 to 1 s), a defender near it 2.8, the man with it 1.8,
// mates 1.5 - what made ours look as if they shifted about for no reason
// (Alex, 2026-12-26). Holding defenders harder to going on as they were
// (steady.ts) took none of it away: whichever way he picks, it is a new one.
//
// So once a trip is played, each man's way is the one nearest it that a body
// goes: how far off it, squared, and how suddenly his push changes, squared and
// so many times (CARRIES), least all told. Runs, stops and turns that last are
// left as they were - half of all spots move under a quarter of an inch, 1 in
// 1,000 more than 4 in. How he came in and where he is at the shot are kept.

// How many times, by who he is and how near the ball a defender is. Fitted to
// 81 SportVU games of 2015-16, .5 to 1 s, settled half courts.
export const CARRIES = { near: 2.3, far: 0.5, mate: 0.4, has: 0.9 };
// (Near till this far from it, far from here on, ft.)
const CARRIES_BY = [12, 20] as const;

export const carriesOf = (
	off: boolean,
	has: boolean,
	// How far from the man with it, ft.
	fromBall: number,
	by: typeof CARRIES = CARRIES,
): number => {
	if (off) {
		return has ? by.has : by.mate;
	}
	const u = Math.max(
		0,
		Math.min(1, (fromBall - CARRIES_BY[0]) / (CARRIES_BY[1] - CARRIES_BY[0])),
	);
	return by.near + (by.far - by.near) * u;
};

// (Held where he is: as good as fixed.)
const HELD = 1e6;

// The way through n spots a tenth apart that carries: xs and ys written over.
// `by` is how many times at each, `held` the first and last so many that stay.
export const carried = (
	xs: Float64Array,
	ys: Float64Array,
	by: ArrayLike<number>,
	n: number,
	held: readonly [number, number],
): void => {
	if (n < held[0] + held[1] + 2) {
		return;
	}
	// The sums' own four rows: a spot with itself, the next, and the two after.
	const a = new Float64Array(n);
	const b = new Float64Array(n);
	const c = new Float64Array(n);
	const d = new Float64Array(n);
	for (let k = 0; k < n; k++) {
		const w = k < held[0] || k >= n - held[1] ? HELD : 1;
		a[k] = w;
		xs[k]! *= w;
		ys[k]! *= w;
	}
	// (How suddenly a push changes: -1, 3, -3, 1 of four spots in a row.)
	for (let k = 0; k + 3 < n; k++) {
		const w = (by[k + 1]! + by[k + 2]!) / 2;
		a[k]! += w;
		a[k + 1]! += 9 * w;
		a[k + 2]! += 9 * w;
		a[k + 3]! += w;
		b[k]! -= 3 * w;
		b[k + 1]! -= 9 * w;
		b[k + 2]! -= 3 * w;
		c[k]! += 3 * w;
		c[k + 1]! += 3 * w;
		d[k]! -= w;
	}
	// Down, then back up.
	for (let k = 0; k < n; k++) {
		const p = a[k]!;
		const q1 = b[k]! / p;
		const q2 = c[k]! / p;
		const q3 = d[k]! / p;
		if (k + 1 < n) {
			a[k + 1]! -= q1 * b[k]!;
			b[k + 1]! -= q1 * c[k]!;
			c[k + 1]! -= q1 * d[k]!;
			xs[k + 1]! -= q1 * xs[k]!;
			ys[k + 1]! -= q1 * ys[k]!;
		}
		if (k + 2 < n) {
			a[k + 2]! -= q2 * c[k]!;
			b[k + 2]! -= q2 * d[k]!;
			xs[k + 2]! -= q2 * xs[k]!;
			ys[k + 2]! -= q2 * ys[k]!;
		}
		if (k + 3 < n) {
			a[k + 3]! -= q3 * d[k]!;
			xs[k + 3]! -= q3 * xs[k]!;
			ys[k + 3]! -= q3 * ys[k]!;
		}
		xs[k]! /= p;
		ys[k]! /= p;
		b[k] = q1;
		c[k] = q2;
		d[k] = q3;
	}
	for (let k = n - 2; k >= 0; k--) {
		for (const at of [xs, ys]) {
			at[k]! -=
				b[k]! * at[k + 1]! +
				(k + 2 < n ? c[k]! * at[k + 2]! : 0) +
				(k + 3 < n ? d[k]! * at[k + 3]! : 0);
		}
	}
};
