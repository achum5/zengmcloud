// THE JERSEY HELD UP, LAID FLAT (see gpu/hung.ts): its back as it was sewn
// before Blender let it hang (tools/court3d-arena/jersey.py has the same
// numbers) - what is painted on it (see hungJersey.ts) goes where this has
// it. How wide and long it is (feet); where its straps are across its top
// (their middles, and half their width: of its width); how deep the back of
// its neck, how far down its armholes go (of its length).
export const FLAT = {
	w: 1.92,
	l: 2.55,
	straps: [0.245, 0.755],
	strap: 0.066,
	neck: 0.062,
	pit: 0.36,
} as const;
// How far apart its corners are in his hands (feet): a player's jersey, some
// 8% bigger than it was sewn (it is drawn as big as his hands have it).
export const HUNG_APART = 1.17;

// Its edges (across and down it, 0 to 1): the back of its neck from one
// strap to the other; an armhole from the outside of its right strap down
// to its side (the left the same, the other way round).
export const neckLine = (n = 24): [number, number][] =>
	Array.from({ length: n + 1 }, (_, i) => {
		const k = (i / n) * 2 - 1;
		const half = FLAT.straps[1] - FLAT.strap - 0.5;
		return [0.5 + k * half, FLAT.neck * (1 - Math.abs(k) ** 2.4) ** (1 / 1.6)];
	});
export const armLine = (n = 24): [number, number][] => {
	const x0 = FLAT.straps[1] + FLAT.strap;
	const P = [
		[x0, 0],
		[x0, 0.2],
		[0.93, FLAT.pit - 0.03],
		[1, FLAT.pit],
	] as const;
	return Array.from({ length: n + 1 }, (_, i) => {
		const t = i / n;
		const w = [(1 - t) ** 3, 3 * (1 - t) ** 2 * t, 3 * (1 - t) * t * t, t ** 3];
		return [0, 1].map((a) =>
			P.reduce((s, p, k) => s + p[a as 0 | 1] * w[k]!, 0),
		) as [number, number];
	});
};
