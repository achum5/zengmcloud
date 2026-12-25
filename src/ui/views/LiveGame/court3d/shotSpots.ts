// The shots of a staged game, and where each was let go from - read off the
// court's own timeline (see gamecast/shots.ts), so a shot chart puts every
// shot exactly where the 3D court shows it taken. (Each team's at the end it
// attacks in the first half, as a chart has it all game: a second-half shot,
// the baskets switched, turned round onto that end - see geometry.ts.)

import type { CourtTimeline } from "./director.ts";
import { forgetTurns, whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, rimX, switchedAt, withEndsAt } from "./geometry.ts";
import type { ShotSpot } from "../gamecast/shots.ts";
import type { Staged } from "./parts.ts";
import { sameEverywhere } from "./sameMath.ts";

export const shotSpots = (tl: CourtTimeline): ShotSpot[] => {
	const out: ShotSpot[] = [];
	const beats = tl.beats;
	let k = 0;
	// (One a line: the shot, not a pass on the way to it.)
	let done = -1;
	for (const s of tl.ball) {
		if (
			s.kind !== "fly" ||
			!("pid" in s.from) ||
			"pid" in s.to ||
			s.from.pid < 0
		) {
			continue;
		}
		while (k + 1 < beats.length && beats[k + 1]!.preStart <= s.t0) {
			k += 1;
		}
		const beat = beats[k];
		if (
			!beat ||
			!beat.type.startsWith("fga") ||
			s.t0 >= beat.end ||
			done === k
		) {
			continue;
		}
		// (Its result is the next line - made, missed, blocked or fouled.)
		const result = beats[k + 1];
		const pid = s.from.pid;
		const tr = tl.tracks.get(pid);
		if (!result || !tr) {
			continue;
		}
		// At his own rim - the shot, not a pass to somewhere on the floor or
		// the other way.
		const to = s.to as { x: number; y: number };
		const turned = switchedAt(tl, s.t0);
		const rx = withEndsAt(tl, s.t0, () => rimX(tr.team));
		if (Math.abs(to.x - rx) > 4 || Math.abs(to.y - COURT_H / 2) > 4) {
			continue;
		}
		done = k;
		// (Only where he is on the floor: not all of him, his hands and his
		// feet, worked out for a spot on a chart.)
		const P = whereIs(tl, pid, s.t0);
		out.push({
			cursor: result.i + 1,
			pid,
			side: tr.team === 1 ? 1 : 0,
			x: turned ? COURT_W - P.x : P.x,
			y: turned ? COURT_H - P.y : P.y,
			made: /^(fg|tp)/.test(result.type),
			three: beat.type === "fgaTp" || beat.type === "fgaTpFake",
		});
	}
	return out;
};

// A game (or a part of one) staged, with its shots worked out along with it:
// where it is staged (see stageCourt.ts - a worker of its own), not on the
// page as each part comes in, the whole game so far's again each time - a
// tenth of a second and more, the picture stopped for it.
export const withSpots = (tl: Staged): Staged => {
	// (In the same sums as the staging: the same spots on every device.)
	tl.spots = sameEverywhere(() => shotSpots(tl));
	// (Not what those sums left kept on him - how his head turned at a
	// moment of it, say: the page works him out in its own.)
	forgetTurns(tl.tracks.values());
	return tl;
};
