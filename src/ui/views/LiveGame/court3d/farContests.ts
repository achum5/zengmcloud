import type { CourtTimeline } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import type { AnimName } from "./poses.ts";

// NOBODY GOES UP AT A SHOT FROM WAY OFF IT. The director gives a man his
// contest where it has him then - right on the shooter - and what comes
// after can put him somewhere else entirely: the learned engine's seconds
// before the shot (see floor/inGame.ts) play him across the lane or out on
// the wing, his jump still on him. Further off the shooter than
// CONTEST_REACH (feet, both as he leaves the floor and at the top of it),
// he does not go up at it at all. (Without the learned engine, the
// director's own contests go up from further off than that 1 time in 100.)
// The man a dunk is thrown down over goes up to block it, too, and comes to
// nothing: one in four of them did it 9 ft and more from the dunk. (A shot
// he does get to is the game's block, and left as it is.)
const CONTESTS = new Set<AnimName>([
	"contest",
	"contestTwo",
	"contestFace",
	"block",
]);
const CONTEST_REACH = 8;
// (The shot he goes up at: the ball leaving a man of theirs for the rim,
// him up no sooner than this before it goes (ms), nor later than this
// after.)
const UP_BEFORE = 1200;
const UP_AFTER = 1000;

export const noFarContests = (tl: CourtTimeline, from = -Infinity): void => {
	const shots: { t: number; pid: number }[] = [];
	const got: { t: number; pid: number }[] = [];
	for (const s of tl.ball) {
		if (s.kind === "fly" && "pid" in s.to) {
			got.push({ t: s.t1, pid: s.to.pid });
		}
		if (s.kind === "fly" && !s.dead && "pid" in s.from && !("pid" in s.to)) {
			shots.push({ t: s.t0, pid: s.from.pid });
		}
	}
	if (shots.length === 0) {
		return;
	}
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0 || !tr.acts.some((a) => CONTESTS.has(a.anim) && a.jump)) {
			continue;
		}
		tr.acts = tr.acts.filter((a) => {
			if (
				!CONTESTS.has(a.anim) ||
				!a.jump ||
				(a.anim === "block" &&
					got.some((g) => g.pid === tr.pid && g.t >= a.t0 && g.t <= a.t1))
			) {
				return true;
			}
			const D = a.t1 - a.t0;
			const up = a.t0 + a.jump[0] * D;
			if (up < from) {
				return true;
			}
			// (The shot he goes up at: theirs, the nearest to then.)
			let shot: { t: number; pid: number } | undefined;
			for (const s of shots) {
				if (s.t < up - UP_AFTER || s.t > up + UP_BEFORE) {
					continue;
				}
				if (tl.tracks.get(s.pid)?.team === tr.team) {
					continue;
				}
				if (!shot || Math.abs(s.t - up) < Math.abs(shot.t - up)) {
					shot = s;
				}
			}
			const str = shot && tl.tracks.get(shot.pid);
			const S = str && floorSpotOf(str, shot!.t);
			if (!S) {
				return true;
			}
			const top = a.t0 + ((a.jump[0] + a.jump[1]) / 2) * D;
			return [up, top].some((t) => {
				const P = floorSpotOf(tr, t);
				return !P || Math.hypot(P.x - S.x, P.y - S.y) <= CONTEST_REACH;
			});
		});
	}
};
