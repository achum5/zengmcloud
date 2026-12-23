import type { TrophyShape } from "../../../../common/realTrophyShapes.ts";

// A TROPHY, AS A SHAPE TO MAKE (see gpu/titleSet.ts): what stands on what,
// from its foot up, in feet. The game's own is one of nobody's - a round
// stepped foot, a tapering column and a ball on it; a real league's own
// trophy is described the same way in its Team Info file, by season (see
// common/realTrophyShapes.ts), and made here as it is described.
export type {
	TrophyPart,
	TrophyShape,
} from "../../../../common/realTrophyShapes.ts";

// THE GAME'S OWN: a round foot in two steps, a fluted column out of it, a
// cup's lip, the ball sat in it.
export const PLAIN_TROPHY: TrophyShape = {
	grip: 0.42,
	parts: [
		{
			kind: "round",
			of: "dark",
			line: [
				[0, 0],
				[0.44, 0],
				[0.45, 0.02],
				[0.45, 0.14],
				[0.43, 0.16],
				[0, 0.16],
			],
		},
		{
			kind: "round",
			of: "gold",
			line: [
				[0.36, 0.16],
				[0.36, 0.23],
				[0.33, 0.26],
				[0.24, 0.29],
				[0.17, 0.36],
				[0.14, 0.5],
				[0.135, 0.72],
				[0.15, 0.95],
				[0.19, 1.14],
				[0.26, 1.3],
				[0.31, 1.38],
				[0.32, 1.42],
				[0.3, 1.43],
				[0.2, 1.36],
				[0, 1.32],
			],
		},
		{ kind: "ball", of: "gold", r: 0.34, at: [1.66, 0] },
	],
};
// A school's: a wooden foot, a gold column on it and the ball.
export const PLAIN_PLAQUE: TrophyShape = {
	grip: 0.42,
	parts: [
		{
			kind: "square",
			of: "wood",
			corner: 0.12,
			line: [
				[0, 0],
				[0.44, 0],
				[0.44, 0.2],
				[0.38, 0.26],
				[0, 0.26],
			],
		},
		{
			kind: "round",
			of: "gold",
			line: [
				[0.26, 0.26],
				[0.24, 0.31],
				[0.15, 0.36],
				[0.12, 0.55],
				[0.12, 0.85],
				[0.15, 1.05],
				[0.23, 1.16],
				[0.24, 1.19],
				[0, 1.15],
			],
		},
		{ kind: "ball", of: "gold", r: 0.32, at: [1.43, 0] },
	],
};
