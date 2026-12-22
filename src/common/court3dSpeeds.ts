// How fast the 3D court plays: 1x is real time - a second of the game in
// a second (bar the dead time it runs through fast) - and quicker from there.
// (4x and 8x were offered till 2026-11-30: saved, they are 2x now. 1.25x
// and 1.75x since 2026-12-07.)
export const COURT3D_SPEEDS = [1, 1.25, 1.5, 1.75, 2] as const;
export type Court3DSpeed = (typeof COURT3D_SPEEDS)[number];

export const parseCourt3DSpeed = (value: unknown): Court3DSpeed => {
	const found = COURT3D_SPEEDS.find((s) => String(s) === String(value));
	if (found !== undefined) {
		return found;
	}
	const n = Number(value);
	return Number.isFinite(n) && n > 2 ? 2 : 1;
};
