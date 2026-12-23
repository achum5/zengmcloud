import type { Rig, Shot } from "./camera.ts";
import type { CrewShot } from "./director.ts";
import { benchX, COURT_W, type Side } from "./geometry.ts";
import { MONITOR, TELLS } from "./reviews.ts";

// THE OFFICIALS, IN CLOSE (see reviews.ts): a broadcast's cameras down at the
// floor for a review and for a word with a man - each a real one in true
// perspective, going in slowly the while. All of them look at the table's side
// of the floor: the near stands are not drawn for a phone (see bowlGl.ts).

type Take = {
	from: [number, number, number];
	to: [number, number, number];
	aim: [number, number, number];
	// How wide a slice across there is in the picture: as it opens, as it is
	// over.
	wide: [number, number];
};
// The two of them bent over the monitor, from the floor past the end of the
// table: far enough round that neither hides the other, the screen between them.
const MONITOR_TAKE: Take = {
	from: [56.4, 9.6, 6.8],
	to: [55.5, 9, 6.6],
	aim: [MONITOR.x + 0.3, -3.9, 4.3],
	wide: [9.6, 8.6],
};
// The one who tells everybody, from in front of him: from the waist up, the
// table and the front rows behind him.
const RULING_TAKE: Take = {
	from: [TELLS.x + 1.6, 18.5, 5.9],
	to: [TELLS.x + 1.4, 17.2, 5.8],
	aim: [TELLS.x + 0.2, TELLS.y, 4.6],
	wide: [9.4, 8.4],
};
// (A phone's, and any at less than its top step of detail: from higher up,
// the front rows and not the building past them.)
const PLAIN_UP = 3.4;

const RIG: Rig = { back: 0, high: 0, slide: 0, upright: false };

// `at`, `side`: who it is on, whose coach. `u` (0 to 1): how far through it.
export const refTake = (
	kind: CrewShot,
	on: { at?: { x: number; y: number }; side?: Side },
	u: number,
	plain: boolean,
	narrow: boolean,
): { shot: Shot; rig: Rig } => {
	const k = u * u * (3 - 2 * u);
	const take =
		kind === "monitor"
			? MONITOR_TAKE
			: kind === "ruling"
				? RULING_TAKE
				: kind === "coach"
					? coachTake(on.at ?? { x: benchX(on.side ?? 0), y: -1.5 })
					: wordTake(on.at ?? { x: COURT_W / 2, y: 3 });
	const at = (i: 0 | 1 | 2) => take.from[i] + (take.to[i] - take.from[i]) * k;
	return {
		shot: {
			x: take.aim[0],
			y: take.aim[1],
			z: take.aim[2] + (narrow ? 0.3 : 0),
			width:
				(take.wide[0] + (take.wide[1] - take.wide[0]) * k) *
				(narrow ? 0.86 : 1),
		},
		rig: {
			...RIG,
			at: { x: at(0), y: at(1), z: at(2) + (plain ? PLAIN_UP : 0) },
		},
	};
};
// The coach, a finger round in the air: from out on the floor, toward the
// middle of it from him, his bench behind him.
const coachTake = (at: { x: number; y: number }): Take => {
	const s = at.x < COURT_W / 2 ? 1 : -1;
	return {
		from: [at.x + s * 6.4, 12.5, 5.7],
		to: [at.x + s * 5.8, 11.6, 5.7],
		aim: [at.x + s * 0.2, at.y, 5],
		wide: [9, 8.2],
	};
};
// The official, the man and his coach by the sideline: from the floor, the
// three of them side on.
const wordTake = (at: { x: number; y: number }): Take => {
	const s = at.x < COURT_W / 2 ? -1 : 1;
	return {
		from: [at.x + s * 0.4 - s * 5, 16.6, 5.9],
		to: [at.x + s * 0.4 - s * 4.2, 15.8, 5.8],
		aim: [at.x + s * 1.7, at.y + 0.4, 4.5],
		wide: [11.4, 10.4],
	};
};
