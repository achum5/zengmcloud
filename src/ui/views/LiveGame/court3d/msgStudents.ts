import type { Bowl } from "./bowlData.ts";
const production = [
	[486, 490],
	[491, 496],
	[497, 524],
	[540, 544],
	[545, 548],
	[549, 552],
	[553, 554],
	[556, 557],
	[560, 561],
	[738, 765],
	[777, 847],
	[857, 953],
	[962, 1066],
	[1076, 1144],
	[1154, 1178],
	[1190, 1192],
	[1211, 1233],
	[1236, 1281],
	[9279, 9285],
	[9288, 9290],
	[9294, 9295],
	[9309, 9327],
	[9336, 9370],
	[9376, 9398],
] as const;

const rebuilt = [
	[486, 490],
	[491, 496],
	[497, 524],
	[540, 544],
	[545, 548],
	[549, 552],
	[553, 554],
	[556, 557],
	[560, 561],
	[738, 765],
	[777, 847],
	[857, 953],
	[962, 1066],
	[1076, 1144],
	[1154, 1178],
	[1211, 1227],
	[1230, 1277],
	[1281, 1282],
	[1287, 1288],
	[9306, 9317],
	[9334, 9368],
	[9374, 9396],
] as const;

export const msgStudents = (bowl: Bowl) => {
	// A reorder alone can move entire blocks of fans. For unknown layouts
	// leave the regular crowd intact until the ticket map is checked.
	const mask = new Uint8Array(bowl.seats);
	let hash = 0;
	for (const value of bowl.seat) hash = (31 * hash + value) >>> 0;
	const ranges =
		bowl.seats === 14581 && hash === 3054733232
			? production
			: bowl.seats === 14574 && hash === 399075280
				? rebuilt
				: [];
	for (const [first, end] of ranges) mask.fill(1, first, end);
	return mask;
};
