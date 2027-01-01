// What the box score says of the gym (see simIntrasquadGame): whose it is,
// as its walls show it, and the seasons it won it all.
export type PracticeGym = {
	tid: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
	imgURL?: string;
	imgURLSmall?: string;
	titles: number[];
};
export const practiceGymOf = (boxScore: unknown): PracticeGym | undefined => {
	const g = (boxScore as { practiceGym?: PracticeGym } | undefined)
		?.practiceGym;
	return g && typeof g.tid === "number"
		? { ...g, titles: Array.isArray(g.titles) ? g.titles : [] }
		: undefined;
};
