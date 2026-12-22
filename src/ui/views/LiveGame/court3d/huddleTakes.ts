import type { Rig, Shot } from "./camera.ts";
import { benchX, type Side } from "./geometry.ts";

// IN ON A HUDDLE at a break, as the broadcast's floor camera has it: stood
// on the floor in front of the bench, over the coach down on his knee - his
// five on their chairs looking up at him, the rest of the team stood behind
// them - going in on it slowly the while. Never from square on: there, the
// coach's back hides the man in the middle.

type Take = {
	// Where its camera is as it opens, and as it is over: feet along the
	// sideline off the middle of the huddle (to one side of it, or the
	// mirror of it to the other), up the floor, up.
	from: [number, number, number];
	to: [number, number, number];
	// What it looks at (the same way about), and how wide a slice across
	// there is in the picture: as it opens, as it is over.
	aim: [number, number, number];
	wide: [number, number];
};
const TAKES: Take[] = [
	// All of them, from out on the floor a little to one side.
	{
		from: [7.4, 18.6, 7.4],
		to: [5.6, 17.6, 6.9],
		aim: [0.1, 0.9, 2.7],
		wide: [16, 14.4],
	},
	// Round to one side and lower: the coach side on, talking, and the men
	// past him.
	{
		from: [11.6, 13.4, 5.6],
		to: [10.4, 13.6, 5.5],
		aim: [-0.6, 1.5, 2.6],
		wide: [14.6, 13.2],
	},
];

// A phone's (and any at less than its top step of detail - see detail.ts):
// from further out and higher up, looking down on them - the crowd past them
// out of the picture. (Low on the floor there are twice the faces to draw.)
const PLAIN: Take = {
	from: [5.2, 20.4, 10],
	to: [4.4, 19.6, 9.4],
	aim: [0.1, 0.9, 2.3],
	wide: [16.6, 15],
};

const RIG: Rig = { back: 0, high: 0, slide: 0, upright: false };

// `pick` (0 to 1): which take it is, and from which side; `u` (0 to 1): how
// far through it; `plain`: a phone's.
export const huddleTake = (
	team: Side,
	pick: number,
	u: number,
	plain: boolean,
): { shot: Shot; rig: Rig } => {
	const n = Math.min(TAKES.length * 2 - 1, Math.floor(pick * TAKES.length * 2));
	const { from, to, aim, wide } = plain ? PLAIN : TAKES[n >> 1]!;
	const s = n % 2 === 0 ? 1 : -1;
	const cx = benchX(team);
	const k = u * u * (3 - 2 * u);
	const at = (i: 0 | 1 | 2) => from[i] + (to[i] - from[i]) * k;
	return {
		shot: {
			x: cx + s * aim[0],
			y: aim[1],
			z: aim[2],
			width: wide[0] + (wide[1] - wide[0]) * k,
		},
		rig: { ...RIG, at: { x: cx + s * at(0), y: at(1), z: at(2) } },
	};
};
