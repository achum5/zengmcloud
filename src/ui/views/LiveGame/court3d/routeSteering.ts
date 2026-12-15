import type { Pt } from "./geometry.ts";
import type { WantTo } from "./stepper.ts";

// Steering straight at a point farther along the route cuts inside every
// curve. Fit the lateral part of a quadratic through the start, midpoint
// and end of the preview. Its starting tangent differs from the chord by
// four times the midpoint's perpendicular offset. Leave the longitudinal
// component alone: the pace planner owns acceleration and stopping.
// (`end` itself where there is nothing to bend, otherwise the aim written
// into `out`: nothing made, a step of every man.)
const mid: Pt = { x: 0, y: 0 };
export const steerAlong = (
	path: WantTo,
	t: number,
	start: Pt,
	end: Pt,
	seconds: number,
	grip: number,
	out: Pt,
): Pt => {
	const x = end.x - start.x;
	const y = end.y - start.y;
	const d2 = x * x + y * y;
	if (seconds <= 0 || d2 < 1) {
		return end;
	}
	if (!path(t + seconds * 500, mid)) {
		return end;
	}
	const mx = mid.x - start.x;
	const my = mid.y - start.y;
	const along = (mx * x + my * y) / d2;
	const bow = (my * x - mx * y) / d2;
	// An endpoint stop, a reversal or a planted cut has no smooth tangent.
	// Fade to ordinary pursuit as the midpoint approaches either end
	// or the turn approaches a right angle. No direction change at
	// the cutoff, even when the preview advances by a whole step.
	const weight = Math.min(
		1,
		(Math.min(along, 1 - along) - 0.2) / 0.15,
		(0.25 - Math.abs(bow)) / 0.1,
		(d2 - 1) / 3,
	);
	if (weight <= 0 || Math.abs(bow) < 1e-6) {
		return end;
	}
	// Lateral acceleration is 8 * offset / duration squared. A sharper
	// bend than the player can sustain must still be rounded.
	const limit = (0.5 * grip * seconds * seconds) / Math.sqrt(d2);
	const k =
		weight *
		weight *
		(3 - 2 * weight) *
		Math.max(-limit, Math.min(limit, 4 * bow));
	out.x = end.x - y * k;
	out.y = end.y + x * k;
	return out;
};
