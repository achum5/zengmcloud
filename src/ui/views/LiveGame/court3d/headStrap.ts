// WHAT IS STRAPPED ROUND HIS HEAD - a headband, the elastic of his goggles or
// his mask: where it goes (see headWear.ts, which makes it), and how it
// presses his hair down (see hairCards.ts).
//
// (faces.js units: across, down, forward of the middle of his face.)

// The middle of his skull, that a strap goes round (and his hair is laid
// round: see hair3d.ts).
export const SKULL_MID = [0, -30, 35] as const;

// A strap round his head: how far down the middle of it is in front, at his
// ears and behind; half as wide as so much, in front and behind; and from
// how far round (0 straight ahead of him) - none of it nearer his nose than
// that - to how far (all the way, unless said).
export type Strap = {
	at: readonly [number, number, number];
	half: readonly [number, number];
	from?: number;
	to?: number;
};
export const strapAt = (s: Strap, th: number) => {
	const [front, ear, back] = s.at;
	// (Level round him, tipped up in front and down behind.)
	const ahead = Math.cos(th);
	return {
		mid: ear + ((ahead >= 0 ? front : back) - ear) * Math.abs(ahead),
		half: s.half[0] + ((s.half[1] - s.half[0]) * (1 - ahead)) / 2,
	};
};

// How far his hair may stand off his skull, so far round his head and down
// it, under what is strapped round it: pressed to so much of it, and up to
// as it was past its edges.
export const PRESSED = 3;
const UP_AGAIN = 0.9;
export const hairUnder = (
	straps: readonly Strap[],
	x: number,
	y: number,
	z: number,
) => {
	let most = Infinity;
	const th = Math.atan2(x - SKULL_MID[0], z - SKULL_MID[2]);
	for (const s of straps) {
		if (Math.abs(th) < (s.from ?? 0)) {
			continue;
		}
		const { mid, half } = strapAt(s, th);
		const past = Math.max(0, Math.abs(y - mid) - half + 1);
		most = Math.min(most, PRESSED + past * UP_AGAIN);
	}
	return most;
};
