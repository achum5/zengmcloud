// (Corner to corner of a picture, and of the one drawn: where, then where in it.)
export const WHOLE_QUAD = new Float32Array([
	-1, -1, 0, 0, 0, 1, -1, 0, 1, 0, 1, 1, 0, 1, 1, -1, 1, 0, 0, 1,
]);

// The same, each corner of it as near as the floor is there, seen by the
// camera whose matrix (column by column) is `m` - what is over its horizon
// further off than anything. (A plane seen is a plane still: its depth so
// much for each step across the picture and up it.)
const ON_FLOOR = new Float32Array(WHOLE_QUAD);
export const onFloor = (m: Float32Array): Float32Array | undefined => {
	// What of x, y and w its depth is, at every x and y on the floor and at
	// its corner: three of each.
	const at = [0, 4, 12].map((c) => [m[c]!, m[c + 1]!, m[c + 3]!, m[c + 2]!]);
	const det = (i: number, j: number, k: number) =>
		at[0]![i]! * (at[1]![j]! * at[2]![k]! - at[1]![k]! * at[2]![j]!) -
		at[0]![j]! * (at[1]![i]! * at[2]![k]! - at[1]![k]! * at[2]![i]!) +
		at[0]![k]! * (at[1]![i]! * at[2]![j]! - at[1]![j]! * at[2]![i]!);
	const all = det(0, 1, 2);
	// (On edge, as good as: no floor to be seen.)
	if (Math.abs(all) < 1e-9) {
		return undefined;
	}
	const a = det(3, 1, 2) / all;
	const b = det(0, 3, 2) / all;
	const c = det(0, 1, 3) / all;
	for (let i = 0; i < 4; i++) {
		ON_FLOOR[i * 5 + 2] =
			a * WHOLE_QUAD[i * 5]! + b * WHOLE_QUAD[i * 5 + 1]! + c;
	}
	return ON_FLOOR;
};
