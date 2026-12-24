import type { Bowl } from "./bowlData.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";

// WHAT A SEAT SEES: whether something of the building - a rail, a deck's
// front, a counter - is between an eye and a spot on the court. Whoever
// has a seat like that sits up, or stands, to see over it.
const clear = (
	{ pos, index, opaque, unit }: Pick<Bowl, "pos" | "index" | "opaque" | "unit">,
	eye: Pt3,
	spot: Pt,
): boolean => {
	const dx = spot.x - eye.x;
	const dy = spot.y - eye.y;
	const dz = -eye.z;
	for (let i = 0; i < opaque; i += 3) {
		const a = index[i]! * 3;
		const b = index[i + 1]! * 3;
		const c = index[i + 2]! * 3;
		const ax = pos[a]! * unit;
		const ay = pos[a + 1]! * unit;
		const az = pos[a + 2]! * unit;
		const bx = pos[b]! * unit - ax;
		const by = pos[b + 1]! * unit - ay;
		const bz = pos[b + 2]! * unit - az;
		const cx = pos[c]! * unit - ax;
		const cy = pos[c + 1]! * unit - ay;
		const cz = pos[c + 2]! * unit - az;
		const px = dy * cz - dz * cy;
		const py = dz * cx - dx * cz;
		const pz = dx * cy - dy * cx;
		const det = bx * px + by * py + bz * pz;
		if (Math.abs(det) < 1e-9) {
			continue;
		}
		const tx = eye.x - ax;
		const ty = eye.y - ay;
		const tz = eye.z - az;
		const u = (tx * px + ty * py + tz * pz) / det;
		if (u < 0 || u > 1) {
			continue;
		}
		const qx = ty * bz - tz * by;
		const qy = tz * bx - tx * bz;
		const qz = tx * by - ty * bx;
		const v = (dx * qx + dy * qy + dz * qz) / det;
		if (v < 0 || u + v > 1) {
			continue;
		}
		// (Up to the floor itself.)
		const at = (cx * qx + cy * qy + cz * qz) / det;
		if (at > 0 && at < 0.99) {
			return false;
		}
	}
	return true;
};

// So much further up (feet) his eyes are for a clear sight of it: of nearly
// all of it, to a few steps in from the edge nearest him - or, if standing
// wouldn't give him that, of the middle.
const STEP = 0.4;
const STOOD = 2.8;
const EDGE = 8;
export const sitsUp = (bowl: Parameters<typeof clear>[0], eye: Pt3): number => {
	const within = (v: number, to: number) =>
		Math.min(to - EDGE, Math.max(EDGE, v));
	const spots = [
		{ x: within(eye.x, COURT_W), y: within(eye.y, COURT_H) },
		{ x: COURT_W / 2, y: COURT_H / 2 },
	];
	for (const spot of spots) {
		for (let up = 0; up <= STOOD; up += STEP) {
			if (clear(bowl, { ...eye, z: eye.z + up }, spot)) {
				// (And a little over it, not along it.)
				return up === 0 ? 0 : up + STEP / 2;
			}
		}
	}
	return 0;
};
