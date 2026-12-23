import { wrapAngle } from "./turnCurve.ts";

// How he is turned while he is at it: which way his hips face every BACK_MS
// from t0 (radians, going on from one to the next).
export type Backed = { t0: number; t1: number; yaw: number[] };
export const BACK_MS = 40;
// (Into it, and out of it, over this long, ms: how he would be turned
// otherwise at each end.)
const TURN_IN = 120;
export const TURN_OUT = 160;
// How much he is at it at t (0 to 1).
export const backedAt = (
	list: readonly Backed[] | undefined,
	t: number,
): number => {
	if (list) {
		for (let i = list.length - 1; i >= 0; i--) {
			const b = list[i]!;
			if (t >= b.t0 && t <= b.t1) {
				return Math.min(
					ease((t - b.t0) / TURN_IN),
					ease((b.t1 - t) / TURN_OUT),
				);
			}
		}
	}
	return 0;
};
export const backedYaw = (
	list: readonly Backed[] | undefined,
	t: number,
	yaw: number,
): number => {
	if (!list) {
		return yaw;
	}
	for (let i = list.length - 1; i >= 0; i--) {
		const b = list[i]!;
		if (t < b.t0 || t > b.t1) {
			continue;
		}
		const f = (t - b.t0) / BACK_MS;
		const k = Math.min(b.yaw.length - 2, Math.floor(f));
		const y = b.yaw[k]! + (b.yaw[k + 1]! - b.yaw[k]!) * Math.min(1, f - k);
		return yaw + wrapAngle(y - yaw) * backedAt(list, t);
	}
	return yaw;
};

const ease = (u: number): number =>
	u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u);
