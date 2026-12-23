import type { Pt } from "./geometry.ts";

// ALL OVER ONE MAN: where those round him stand, a man won it for them. In
// rows, each further out than the last - at his sides and behind him, not in
// between him and the near side of the floor, where every camera and most of
// the building is looking at him from.
const ROWS = [
	{ r: 2.6, n: 4, step: 47 },
	{ r: 4.9, n: 5, step: 42 },
	{ r: 6.9, n: 6, step: 34 },
	{ r: 8.9, n: 8, step: 25 },
] as const;
// A championship: shoulder to shoulder, all of them in on him as one (`close`)
// - near enough for an arm round the next man.
const CLOSE = [
	{ r: 1.9, n: 4, step: 52 },
	{ r: 3.75, n: 5, step: 32 },
	{ r: 5.6, n: 6, step: 21 },
	{ r: 7.4, n: 8, step: 16 },
] as const;
export const mobSpot = (
	heart: Pt,
	row: 0 | 1 | 2 | 3,
	k: number,
	close = false,
): Pt => {
	const { r, n, step } = (close ? CLOSE : ROWS)[row];
	const a = ((-90 + (k - (n - 1) / 2) * step) * Math.PI) / 180;
	return { x: heart.x + Math.cos(a) * r, y: heart.y + Math.sin(a) * r };
};

// The first row's places for men coming from `from`, each his own: the least
// ground covered between them - so nobody cuts across another, or has to go
// round them all to get to his.
export const mobPlaces = (
	heart: Pt,
	from: readonly Pt[],
	close = false,
): Pt[] => {
	const spots = from.map((_, k) => mobSpot(heart, 0, k, close));
	let best: Pt[] = spots;
	let least = Infinity;
	const tried: Pt[] = [];
	const go = (sum: number) => {
		const k = tried.length;
		if (sum >= least) {
			return;
		}
		if (k === from.length) {
			least = sum;
			best = [...tried];
			return;
		}
		for (const p of spots) {
			if (!tried.includes(p)) {
				tried.push(p);
				// (Squared: one long way round worse than two short ones.)
				go(sum + (p.x - from[k]!.x) ** 2 + (p.y - from[k]!.y) ** 2);
				tried.pop();
			}
		}
	};
	go(0);
	return best;
};

// The bench's, coming out from `from`: in the rows behind those five, the
// nearest of them to it in the nearest row, each row from one side round to
// the other as they come - so nobody crosses in front of anybody.
export const mobRows = (
	heart: Pt,
	from: readonly Pt[],
	close = false,
): Pt[] => {
	const near = from
		.map((p, i) => ({ p, i, d: Math.hypot(p.x - heart.x, p.y - heart.y) }))
		.sort((a, b) => a.d - b.d || a.i - b.i);
	const out: Pt[] = [];
	let k = 0;
	for (const row of [1, 2, 3] as const) {
		const n = ROWS[row].n;
		const men = near.slice(k, row === 3 ? undefined : k + n);
		k += men.length;
		men.sort((a, b) => a.p.x - b.p.x || a.i - b.i);
		// (Not a whole row of them: in the middle of it.)
		const lead = Math.floor(Math.max(0, n - men.length) / 2);
		for (const [j, m] of men.entries()) {
			out[m.i] = mobSpot(heart, row, lead + j, close);
		}
	}
	return out;
};
