import type { CourtTimeline } from "./director.ts";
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
};

// The camera stays on the floor side of the front row, and off the far
// sideline.
const CAM_NEAR = COURT_H + 2;
// ... and round from square across the floor no further than this (degrees),
// a step at a time: always from the near side, as every other camera is.
const ROUND = 60;
const ROUND_STEP = 15;

const DEG = Math.PI / 180;

export const middleOf = (spots: readonly Pt[]): Pt => ({
	x: spots.reduce((a, p) => a + p.x, 0) / Math.max(1, spots.length),
	y: spots.reduce((a, p) => a + p.y, 0) / Math.max(1, spots.length),
});
// THE CAMERA FOR A LOOK: of the places round from square across the floor,
// the one with the fewest in the way, nobody right behind them, and
// their faces to it.
export const cameraFor = (
	tl: CourtTimeline,
	look: Subject,
	others: readonly number[],
) => {
	const { frame } = look;
	const steps = look.steps ?? 3;
	const times = Array.from(
		{ length: steps },
		(_, k) => look.t0 + (look.t1 - look.t0) * (0.15 + (0.7 * k) / (steps - 1)),
	);
	// (As much for each of them, however many.)
	const each = 3 / steps;
	const at = times.map((t) => look.at(t));
	const aim = middleOf(at);
	const men = times.map((t) => others.map((pid) => whereIs(tl, pid, t)));
	// (`blocked`: how much of that is men in the way.)
	let best: { cam: Pt3; cost: number; blocked: number } | undefined;
	for (let deg = -ROUND; deg <= ROUND; deg += ROUND_STEP) {
		const dir = { x: Math.sin(deg * DEG), y: Math.cos(deg * DEG) };
		// (As far back as the front row lets it.)
		const back = Math.min(frame.back, (CAM_NEAR - aim.y) / dir.y);
		if (back < frame.back * 0.45) {
			continue;
		}
		const cam = { x: aim.x + dir.x * back, y: aim.y + dir.y * back };
		if (cam.x < 3 || cam.x > COURT_W - 3) {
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
						blocked += (off < half * 0.6 ? 2 : 0.7) * each;
					}
				} else if (along < reach + 14 && off < half * 0.5) {
					cost += 0.35 * each;
				}
			}
		}
		cost += blocked;
		if (look.faces.length > 0) {
			const seen = Math.max(
				...look.faces.map((f) => f.x * dir.x + f.y * dir.y),
			);
			cost += (1 - seen) * look.care;
		}
		if (!best || cost < best.cost) {
			best = { cam: { ...cam, z: frame.high }, cost, blocked };
		}
	}
	return best;
};
