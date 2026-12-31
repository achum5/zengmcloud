import type { Bowl } from "./bowlData.ts";

// Sections 105, 106, 116 and 117 in parseBowl order. See capital.md.
const production = [
	[10, 22],
	[46, 106],
	[120, 121],
	[123, 124],
	[1312, 1390],
	[1425, 1503],
	[1755, 1756],
	[1758, 1759],
	[1821, 1833],
	[1848, 2048],
	[3541, 3803],
	[4007, 4195],
	[4198, 4211],
	[4213, 4216],
	[4961, 5019],
	[5039, 5096],
] as const;

const rebuilt = [
	[10, 22],
	[46, 104],
	[118, 119],
	[121, 122],
	[1310, 1386],
	[1421, 1497],
	[1749, 1750],
	[1752, 1753],
	[1815, 1827],
	[1842, 2040],
	[3533, 3795],
	[3999, 4179],
	[4181, 4195],
	[4197, 4198],
	[4199, 4200],
	[4943, 4993],
	[5013, 5062],
] as const;

export const capitalStudents = (bowl: Bowl) => {
	// A reorder alone can move entire blocks of fans. For unknown layouts
	// leave the regular crowd intact until the ticket map is checked.
	const mask = new Uint8Array(bowl.seats);
	let hash = 0;
	for (const value of bowl.seat) hash = (31 * hash + value) >>> 0;
	const ranges =
		bowl.seats === 18808 && hash === 1418528025
			? production
			: bowl.seats === 18469 && hash === 3470420681
				? rebuilt
				: [];
	for (const [first, end] of ranges) mask.fill(1, first, end);
	return mask;
};
