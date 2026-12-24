import type { Bowl } from "./bowlData.ts";
import { COURT_H, COURT_W, type Pt3 } from "./geometry.ts";

// WHAT A SEAT SEES: whether something of the building - a rail, a deck's
// front, a counter - is between an eye and a spot on the court. Whoever
// has a seat like that sits up, or stands, to see over it.
const clear = (
	{ pos, index, opaque, unit }: Pick<Bowl, "pos" | "index" | "opaque" | "unit">,
	eye: Pt3,
	spot: Pt3,
): boolean => {
	const dx = spot.x - eye.x;
	const dy = spot.y - eye.y;
	const dz = spot.z - eye.z;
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
		// (Up to the spot itself.)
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
// And with that sight of it, something right in front of him - the counter a
// row of stools is at, a deck's front - may still have the foot of his
// picture to itself, a third of it. He is up a little more then (a stool is
// higher than a seat; anybody in a front row leans out over it), till
// looking so far down past the middle of the court he sees over it, out to an
// arm's length and more: the most he can of these, no more than so far up.
const REACH = 3.5;
const PAST = [14, 10, 6].map((deg) => (deg * Math.PI) / 180);
const LEANS = 1.4;
// (`eyeAt`: where his eyes are, so far up. Undefined: not a sight of the court
// from there however he sits - behind a pillar, in under a box.)
export const sitsUp = (
	bowl: Parameters<typeof clear>[0],
	eyeAt: (up: number) => Pt3,
): number | undefined => {
	const eye = eyeAt(0);
	const within = (v: number, to: number) =>
		Math.min(to - EDGE, Math.max(EDGE, v));
	const mid = { x: COURT_W / 2, y: COURT_H / 2, z: 0 };
	const spots = [
		{ x: within(eye.x, COURT_W), y: within(eye.y, COURT_H), z: 0 },
		mid,
	];
	const upFor = (from: number, most: number, spots: (e: Pt3) => Pt3[]) => {
		for (let up = from; up <= most + 1e-6; up += STEP) {
			const e = eyeAt(up);
			if (spots(e).every((spot) => clear(bowl, e, spot))) {
				return up;
			}
		}
		return undefined;
	};
	for (const spot of spots) {
		const up = upFor(0, STOOD, () => [spot]);
		if (up === undefined) {
			continue;
		}
		// (And a little over it, not along it.)
		const seen = up === 0 ? 0 : up + STEP / 2;
		const dx = mid.x - eye.x;
		const dy = mid.y - eye.y;
		const off = Math.hypot(dx, dy);
		for (const past of PAST) {
			const over = upFor(seen, Math.max(seen, LEANS), (e) =>
				[past, past / 2].map((more) => ({
					x: e.x + (dx / off) * REACH,
					y: e.y + (dy / off) * REACH,
					z: e.z - Math.tan(Math.atan2(e.z, off) + more) * REACH,
				})),
			);
			if (over !== undefined) {
				return over;
			}
		}
		return seen;
	}
	return undefined;
};
