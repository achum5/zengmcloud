import type { FloorRect } from "./floorAround.ts";

// Positions and UVs for the four corners in flatVao order. Cropping the
// image must not move a baseline or stretch the center mark.
export const floorQuadVertices = (rect: FloorRect, deck?: FloorRect) => {
	const x0 = deck ? Math.max(rect.x0, deck.x0) : rect.x0;
	const x1 = deck ? Math.min(rect.x1, deck.x1) : rect.x1;
	const y0 = deck ? Math.max(rect.y0, deck.y0) : rect.y0;
	const y1 = deck ? Math.min(rect.y1, deck.y1) : rect.y1;
	if (x0 >= x1 || y0 >= y1) {
		return undefined;
	}
	const w = rect.x1 - rect.x0;
	const h = rect.y1 - rect.y0;
	const u0 = (x0 - rect.x0) / w;
	const u1 = (x1 - rect.x0) / w;
	const v0 = (y0 - rect.y0) / h;
	const v1 = (y1 - rect.y0) / h;
	return new Float32Array([
		x0, y0, 0, u0, v0,
		x1, y0, 0, u1, v0,
		x1, y1, 0, u1, v1,
		x0, y1, 0, u0, v1,
	]);
};
