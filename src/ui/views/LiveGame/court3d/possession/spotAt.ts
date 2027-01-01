import type { Move, Track } from "../director.ts";
import { alongShape, evenShape, runShape } from "../motion.ts";

// (The length of a run, ft.)
export const len = (m: Move) =>
	Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);

export const moveShape = (m: Move, distance: number) =>
	(m.steady ? evenShape : runShape)(
		distance,
		(m.t1 - m.t0) / 1000,
		m.v0 ?? 0,
		m.v1 ?? 0,
	);

// WHERE A MAN IS AT A MOMENT, by his runs alone. (In a place of its own: the
// drawing and the sounds ask it too, and have no use for how a possession is
// played - see through.ts.)
//
// Sample movement independently of the defensive animation so
// contest planning preserves the gap through acceleration and braking.
export const sampleSpot = (tr: Track, t: number, planningPickup: boolean) => {
	let at = tr.start;
	for (const m of tr.moves) {
		if (m.t0 > t) {
			break;
		}
		if (t < m.t1 && m.t1 > m.t0) {
			// Before pickup planning, an unpaced dribble still has a provisional stop.
			const provisional =
				planningPickup && m.anim === "dribble" && !m.steady && !m.v0 && !m.v1;
			// Constant-speed flight is already linear. Preserve exact release coordinates.
			const L = provisional ? 0 : len(m);
			const uniform =
				m.v0 !== undefined &&
				m.v0 === m.v1 &&
				Math.abs(L - (m.v0 * (m.t1 - m.t0)) / 1000) < 1e-6;
			const u =
				L > 0 && !uniform
					? alongShape(moveShape(m, L), (t - m.t0) / 1000) / L
					: (t - m.t0) / (m.t1 - m.t0);
			return {
				x: m.from.x + (m.to.x - m.from.x) * u,
				y: m.from.y + (m.to.y - m.from.y) * u,
			};
		}
		at = m.to;
	}
	return { ...at };
};
export const spotAt = (tr: Track, t: number): { x: number; y: number } =>
	sampleSpot(tr, t, false);
