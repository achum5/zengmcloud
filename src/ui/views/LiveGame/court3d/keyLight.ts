// THE WAY TO THE KEY LIGHT, in the frame the camera's ways are given in:
// over him, toward the camera and to its left (as meshGl.ts realLit has
// it) - `toward` the camera and to its `right`, `up` - in a room of its
// own, as its lamps have it (`way`: so much up, toward the camera and to its
// right - see lamps.ts).
export const KEY_TOWARD = 0.35;
export const KEY_LEFT = 0.4;
const BUILDING_KEY = [1, KEY_TOWARD, -KEY_LEFT];
export const keyWay = (
	toward: readonly [number, number, number],
	right: readonly [number, number, number],
	up: readonly [number, number, number],
	out: Float32Array | number[] = [0, 0, 0],
	way: ArrayLike<number> = BUILDING_KEY,
) => {
	const flat = (v: readonly [number, number, number]) => {
		const d = v[0] * up[0] + v[1] * up[1] + v[2] * up[2];
		const x = v[0] - up[0] * d;
		const y = v[1] - up[1] * d;
		const z = v[2] - up[2] * d;
		const l = Math.hypot(x, y, z);
		return l > 1e-4 ? [x / l, y / l, z / l] : [0, 0, 0];
	};
	const hv = flat(toward);
	const side = flat(right);
	let l = 0;
	for (let k = 0; k < 3; k++) {
		out[k] = up[k]! * way[0]! + hv[k]! * way[1]! + side[k]! * way[2]!;
		l += out[k]! * out[k]!;
	}
	l = Math.sqrt(l) || 1;
	for (let k = 0; k < 3; k++) {
		out[k]! /= l;
	}
	return out;
};
