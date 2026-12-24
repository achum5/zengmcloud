// THE LOCKS OF HAIR ON HIS CARDS, SMALL (small.bin - see small.py): each
// picture of them (see court3d/hairCards.ts cardsAtlas) at the size a cast
// needs - how lit a lock is there, how much of it is hair.
export type Locks = { w: number; h: number; px: Uint8Array };
export const parseLocks = (b: ArrayBuffer): Map<string, Locks> => {
	const v = new DataView(b);
	const out = new Map<string, Locks>();
	if (v.getUint32(0, true) !== 0x4b434f4c) {
		return out;
	}
	const n = v.getUint32(4, true);
	let at = 8 + n * 12;
	for (let i = 0; i < n; i++) {
		const o = 8 + i * 12;
		let name = "";
		for (let k = 0; k < 8 && v.getUint8(o + k) !== 0; k++) {
			name += String.fromCodePoint(v.getUint8(o + k));
		}
		const w = v.getUint16(o + 8, true);
		const h = v.getUint16(o + 10, true);
		out.set(name, { w, h, px: new Uint8Array(b, at, w * h * 2) });
		at += w * h * 2;
	}
	return out;
};
