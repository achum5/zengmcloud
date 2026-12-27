// HOW HIGH A REAL MAN GOES UP AT A SHOT (or for a ball he doesn't get), and so how
// long he is off the floor for it: about half as high as he is staged. Real ones
// timed off film (roles/kinds.py, see tools/court3d-film): .45 ft for the middle
// one, .9 for one in ten - staged .97 and 1.7. (One who gets the ball, or a hand on
// it, is up where it is: his leap stays as it is.) Laid in a piece all staged, for
// the picture alone: nothing of the game goes by it, so it is the same game as one
// without film.

import { GRAVITY } from "../bounce.ts";
import type { Act, CourtTimeline } from "../director.ts";
import type { AnimName } from "../poses.ts";
import { filmFor } from "./load.ts";

const AT_NOTHING = new Set<AnimName>([
	"contest",
	"contestTwo",
	"contestFace",
	"rebound",
	"board",
]);
// (A hand up and hardly off his heels stays that: from LOW feet up, SHARE of the
// rest.)
const LOW = 0.15;
const SHARE = 0.46;
export const realLeap = (act: Act): Act => {
	if (!act.jump || act.reach || act.tap || !AT_NOTHING.has(act.anim)) {
		return act;
	}
	const [u0, u1, staged] = act.jump;
	const D = act.t1 - act.t0;
	if (!(staged > LOW && u1 > u0 && D > 0)) {
		return act;
	}
	const peak = LOW + SHARE * (staged - LOW);
	// (At the top of it when he was.)
	const top = (u0 + u1) / 2;
	const half = Math.min(
		(u1 - u0) / 2,
		(Math.sqrt((2 * peak) / GRAVITY) * 1000) / D,
	);
	return { ...act, jump: [top - half, top + half, peak] };
};
export const realLeaps = (tl: CourtTimeline): void => {
	if (!filmFor(tl)?.leaps) {
		return;
	}
	for (const tr of tl.tracks.values()) {
		tr.acts = tr.acts.map(realLeap);
	}
};
