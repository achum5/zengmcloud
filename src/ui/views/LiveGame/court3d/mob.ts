import type { Pt } from "./geometry.ts";

// ALL OVER ONE MAN: where those round him stand, a man won it for them. In
// rows, each further out than the last - at his sides and behind him, not in
// between him and the near side of the floor, where every camera and most of
// the building is looking at him from.
const ROWS = [
	{ r: 2.6, n: 4, step: 47 },
	{ r: 4.9, n: 5, step: 42 },
	{ r: 6.9, n: 6, step: 34 },
] as const;
// (How many in the bench's first row of it, the row behind it full.)
export const MOB_FIRST = ROWS[1].n;
export const mobSpot = (heart: Pt, row: 0 | 1 | 2, k: number): Pt => {
	const { r, n, step } = ROWS[row];
	const a = ((-90 + (k - (n - 1) / 2) * step) * Math.PI) / 180;
	return { x: heart.x + Math.cos(a) * r, y: heart.y + Math.sin(a) * r };
};

// The first row's places for men coming from `from`, each his own: the least
// ground covered between them - so nobody cuts across another, or has to go
// round them all to get to his.
export const mobPlaces = (heart: Pt, from: readonly Pt[]): Pt[] => {
	const spots = from.map((_, k) => mobSpot(heart, 0, k));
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
