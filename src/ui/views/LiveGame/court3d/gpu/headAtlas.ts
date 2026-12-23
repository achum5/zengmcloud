// THE HEADS' PICTURES ON ONE TEXTURE (see scene.ts headsKept, headsDraw), so
// the card draws them all at once - not each from a texture of its own, a
// draw of its own and six numbers sent for it: on a phone's card, each draw
// costs it more than all the pixels of a head. Squares of it handed out,
// each a power of two on a side: a free square split in four for a smaller
// one, the four put back together once all four are free again.

export type Slot = { x: number; y: number; side: number };
type Square = Slot & { used: boolean; quarters?: Square[] };
export type Atlas = {
	side: number;
	tall: number;
	least: number;
	root: Square;
};

// (`half`: only half as tall - the two squares under its middle not there to
// be handed out.)
export const atlasOf = (side: number, least: number, half = false): Atlas => {
	const root: Square = { x: 0, y: 0, side, used: false };
	if (half) {
		root.quarters = inFour(root);
		root.quarters[2]!.used = true;
		root.quarters[3]!.used = true;
	}
	return { side, tall: half ? side / 2 : side, least, root };
};
const inFour = ({ x, y, side }: Square): Square[] => {
	const h = side / 2;
	return [
		{ x, y, side: h, used: false },
		{ x: x + h, y, side: h, used: false },
		{ x, y: y + h, side: h, used: false },
		{ x: x + h, y: y + h, side: h, used: false },
	];
};

// The side of the square a picture this big goes in.
export const sideFor = (a: Atlas, w: number, h: number): number => {
	let side = a.least;
	while (side < Math.max(w, h)) {
		side *= 2;
	}
	return side;
};

// A free square this big (none, if there is no room): out of the smallest
// free one there is that it fits in, split down to it.
export const slotIn = (a: Atlas, side: number): Slot | undefined => {
	if (side > a.side) {
		return undefined;
	}
	let best: Square | undefined;
	const look = (s: Square) => {
		if (s.used || s.side < side || (best && best.side === side)) {
			return;
		}
		if (s.quarters) {
			for (const q of s.quarters) {
				look(q);
			}
		} else if (!best || s.side < best.side) {
			best = s;
		}
	};
	look(a.root);
	// (Set in `look`, which the type checker doesn't follow.)
	let s = best as Square | undefined;
	if (!s) {
		return undefined;
	}
	while (s.side > side) {
		s.quarters = inFour(s);
		s = s.quarters[0]!;
	}
	s.used = true;
	return { x: s.x, y: s.y, side: s.side };
};

// The square given back: free, and put back together with the rest of its
// square once they are all free.
export const slotOut = (a: Atlas, slot: Slot) => {
	const free = (s: Square) => {
		if (s.side === slot.side) {
			if (s.x === slot.x && s.y === slot.y) {
				s.used = false;
			}
			return;
		}
		const q = s.quarters;
		if (!q) {
			return;
		}
		const h = s.side / 2;
		free(q[(slot.x >= s.x + h ? 1 : 0) + (slot.y >= s.y + h ? 2 : 0)]!);
		if (q.every((x) => !x.used && !x.quarters)) {
			s.quarters = undefined;
		}
	};
	free(a.root);
};

// How much of it is handed out (0 - 1).
export const atlasUsed = (a: Atlas): number => {
	const used = (s: Square): number =>
		s.used
			? s.side * s.side
			: (s.quarters ?? []).reduce((sum, q) => sum + used(q), 0);
	// (What is not there of its square counted as used, in there.)
	const none = a.side * (a.side - a.tall);
	return (used(a.root) - none) / (a.side * a.tall);
};
