import type { Chase, CourtTimeline } from "./director.ts";
import { whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";

// A LONG LENS FROM THE FLOOR, IN CLOSE ON WHAT IS THERE: where its camera
// goes for the best look at it (after the horn, see afterHorn.ts; a shooter
// shown again, see scene.ts shooterLook).

// How wide a slice across where they stand is in the picture (feet), how
// high it looks, how far off its camera is and how high up.
export type Lens = { width: number; z: number; back: number; high: number };

// What it is of: where at t, from t0 to t1, which way it is best seen from
// (unit vectors: any of them), if any, and how much that matters.
export type Subject = {
	t0: number;
	t1: number;
	at: (t: number) => Pt;
	faces: Pt[];
	care: number;
	frame: Lens;
	// How many times through it who is in the way is asked (three, not said).
	steps?: number;
	// Not from the near side but from in front of the seats he is in, down on
	// the floor: the way the floor is from there (a unit vector), and how far
	// round from square to them it goes at the least (degrees).
	floor?: Pt & { least?: number };
	// From up in the stands, the game's own camera's side: over everybody in
	// the front rows, as far back as its lens asks - and round from square as
	// far as this (degrees): past ROUND, the operator behind the baseline.
	stands?: number;
};

// The camera stays on the floor side of the front row, and off the far
// sideline.
const CAM_NEAR = COURT_H + 2;
// ... and round from square across the floor no further than this (degrees),
// a step at a time: always from the near side, as every other camera is.
const ROUND = 60;
const ROUND_STEP = 15;

const DEG = Math.PI / 180;

// Down on the floor, looking at the seats: this far in from its lines, and
// round as far as this.
const FLOOR_IN = 1.5;
const FLOOR_ROUND = 60;
// (As far back that way as there is floor.)
const floorBack = (aim: Pt, dir: Pt, back: number): number => {
	const till = (at: number, d: number, most: number) =>
		d > 0.01
			? (most - FLOOR_IN - at) / d
			: d < -0.01
				? (FLOOR_IN - at) / d
				: Infinity;
	return Math.min(
		back,
		till(aim.x, dir.x, COURT_W),
		till(aim.y, dir.y, COURT_H),
	);
};

// (Behind a baseline, no further than the photographers and the first rows:
// this far past it.)
const BASELINE_PAST = 12;
const baselineBack = (aim: Pt, dir: Pt, back: number): number =>
	Math.min(
		back,
		(dir.x > 0 ? COURT_W + BASELINE_PAST - aim.x : aim.x + BASELINE_PAST) /
			Math.abs(dir.x),
	);

export const middleOf = (spots: readonly Pt[]): Pt => ({
	x: spots.reduce((a, p) => a + p.x, 0) / Math.max(1, spots.length),
	y: spots.reduce((a, p) => a + p.y, 0) / Math.max(1, spots.length),
});
// Whether a man gone after a ball is one the game's own camera can't show:
// in among the people along the floor, or this near the near sideline (feet)
// - it is up behind the people there.
const HIDDEN = 3;
export const chaseShown = (c: Chase): boolean =>
	c.seats === true || c.at.y > COURT_H - HIDDEN;
// Shown again from his last strides to where he ends up (ms).
const CHASE_FROM = 650;
const CHASE_TO = 1000;
export const chaseSpan = (c: Chase): [number, number] => [
	c.t0 - CHASE_FROM,
	Math.min(c.there + CHASE_TO, c.t1),
];

// How much of the picture a man stood `off` feet in front of whom it is of
// takes up, 0 to 1, from as high up as its camera is (and `reach` away): over
// his head, none of it.
const HEAD_TOP = 6.8;
const covers = (frame: Lens, off: number, reach: number): number => {
	const foot = frame.z - frame.width * 0.28;
	const over = foot + ((frame.high - foot) * off) / reach;
	return Math.min(1, Math.max(0, (HEAD_TOP - over) / 2.6));
};
// When, through a look, who is in the way of it is asked.
export const lookedAt = (t0: number, t1: number, steps: number): number[] =>
	Array.from(
		{ length: steps },
		(_, k) => t0 + (t1 - t0) * (0.15 + (0.7 * k) / (steps - 1)),
	);

// THE CAMERA FOR A LOOK: of the places round from square across the floor,
// the one with the fewest in the way, nobody right behind them, and
// their faces to it.
export const cameraFor = (
	tl: CourtTimeline,
	look: Subject,
	others: readonly number[],
	// (Anybody else on the floor.)
	more?: (t: number) => readonly Pt[],
) => {
	const { frame, floor, stands } = look;
	const steps = look.steps ?? 3;
	const times = lookedAt(look.t0, look.t1, steps);
	// (As much for each of them, however many.)
	const each = 3 / steps;
	const at = times.map((t) => look.at(t));
	const aim = middleOf(at);
	const men = times.map((t) => [
		...others.map((pid) => whereIs(tl, pid, t)),
		...(more?.(t) ?? []),
	]);
	// (`blocked`: how much of that is men in the way.)
	let best:
		| { cam: Pt3; cost: number; blocked: number; seen: number }
		| undefined;
	const round = floor ? FLOOR_ROUND : (stands ?? ROUND);
	for (let deg = -round; deg <= round; deg += ROUND_STEP) {
		if (floor?.least !== undefined && Math.abs(deg) < floor.least) {
			continue;
		}
		const sin = Math.sin(deg * DEG);
		const cos = Math.cos(deg * DEG);
		const dir = floor
			? { x: floor.x * cos - floor.y * sin, y: floor.y * cos + floor.x * sin }
			: { x: sin, y: cos };
		// (As far back as the front row lets it.)
		const back = floor
			? floorBack(aim, dir, frame.back)
			: stands !== undefined
				? Math.abs(deg) > ROUND
					? baselineBack(aim, dir, frame.back)
					: frame.back
				: Math.min(frame.back, (CAM_NEAR - aim.y) / dir.y);
		if (back < frame.back * 0.45) {
			continue;
		}
		const cam = { x: aim.x + dir.x * back, y: aim.y + dir.y * back };
		if (!floor && stands === undefined && (cam.x < 3 || cam.x > COURT_W - 3)) {
			continue;
		}
		let cost = Math.abs(deg) / 150 + (1 - back / frame.back) * 0.8;
		let blocked = 0;
		for (const [i, spots] of men.entries()) {
			const S = at[i]!;
			for (const p of spots) {
				const rx = p.x - cam.x;
				const ry = p.y - cam.y;
				const along = -(rx * dir.x + ry * dir.y);
				const reach = -((S.x - cam.x) * dir.x + (S.y - cam.y) * dir.y);
				if (along < 0.5) {
					continue;
				}
				// (How far off the line to them, at how far off they are.)
				const off =
					(Math.abs(
						rx * dir.y -
							ry * dir.x -
							((S.x - cam.x) * dir.y - (S.y - cam.y) * dir.x) * (along / reach),
					) *
						reach) /
					along;
				const half = frame.width / 2;
				if (along < reach - 1) {
					// In front of them: in the way of them, or only at the edge.
					if (off < half + 1) {
						blocked +=
							(off < half * 0.6 ? 2 : 0.7) *
							each *
							(stands !== undefined ? covers(frame, reach - along, reach) : 1);
					}
				} else if (along < reach + 14 && off < half * 0.5) {
					cost += 0.35 * each;
				}
			}
		}
		cost += blocked;
		let seen = 1;
		if (look.faces.length > 0) {
			seen = Math.max(
				...look.faces.map((f) => f.x * dir.x + f.y * dir.y),
			);
			cost += (1 - seen) * look.care;
		}
		if (!best || cost < best.cost) {
			best = { cam: { ...cam, z: frame.high }, cost, blocked, seen };
		}
	}
	return best;
};
