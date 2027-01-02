import type { CourtTimeline } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { type Pt, rimPt } from "./geometry.ts";
import type { AnimName } from "./poses.ts";

const gap = (a: Pt, b: Pt): number => Math.hypot(a.x - b.x, a.y - b.y);

// NOBODY GOES UP AT A SHOT FROM WAY OFF IT. The director gives a man his
// contest where it has him then - right on the shooter - and what comes
// after can put him somewhere else entirely: the learned engine's seconds
// before the shot (see floor/inGame.ts) play him across the lane or out on
// the wing, his jump still on him. Further off the shooter than
// CONTEST_REACH as the ball leaves his hand (feet; in by the rim,
// CONTEST_CLOSE), he does not go up at it at all: it is where he is then that
// counts, not where his run has him by the time he could be in the air. He
// comes on with a hand up at the most (see rimWall.ts), and is off to the glass.
// The man a dunk is thrown down over goes up to block it, too, and comes to
// nothing: one in four of them did it 9 ft and more from the dunk. (A shot
// he does get to is the game's block, and left as it is.)
const CONTESTS = new Set<AnimName>([
	"contest",
	"contestTwo",
	"contestFace",
	"block",
]);
export const CONTEST_REACH = 7.5;
const CONTEST_CLOSE = 6;
const CLOSE = 8;
// (The shot he goes up at: the ball leaving a man of theirs for the rim,
// him up no sooner than this before it goes (ms), nor later than this
// after.)
const UP_BEFORE = 1200;
const UP_AFTER = 1000;
// (And nobody goes up at one that is gone: off the floor later than this after it
// left, ms - see LEAP_LATE in rimWall.ts.)
const GONE = 160;

export const noFarContests = (tl: CourtTimeline, from = -Infinity): void => {
	const shots: { t: number; pid: number; most: number }[] = [];
	const got: { t: number; pid: number }[] = [];
	for (const s of tl.ball) {
		if (s.kind !== "fly") {
			continue;
		}
		if ("pid" in s.to) {
			got.push({ t: s.t1, pid: s.to.pid });
		}
		// (One blocked, too: off a hand of theirs on its way up, see blocks.ts.)
		if (
			!s.dead &&
			"pid" in s.from &&
			(!("pid" in s.to) ||
				(s.to.hand !== undefined &&
					tl.tracks.get(s.to.pid)?.team !== tl.tracks.get(s.from.pid)?.team))
		) {
			const by = tl.tracks.get(s.from.pid);
			const S = by && floorSpotOf(by, s.t0);
			const most =
				S && Math.min(gap(S, rimPt(0)), gap(S, rimPt(1))) < CLOSE
					? CONTEST_CLOSE
					: CONTEST_REACH;
			shots.push({ t: s.t0, pid: s.from.pid, most });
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
			let shot: (typeof shots)[number] | undefined;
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
			if (shot && up > shot.t + GONE && a.anim !== "block") {
				return false;
			}
			const str = shot && tl.tracks.get(shot.pid);
			const S = str && floorSpotOf(str, shot!.t);
			if (!S) {
				return true;
			}
			const P = floorSpotOf(tr, shot!.t);
			return !P || gap(P, S) <= shot!.most;
		});
	}
};

// NOR HIS CHEST AT NOBODY'S: two of them up into each other after a big one, and
// what came after has them across the floor from each other by then.
const BUMP_FAR = 3.5;
export const noFarBumps = (tl: CourtTimeline, from = -Infinity): void => {
	const all = [...tl.tracks.values()].flatMap((tr) =>
		tr.acts
			.filter((a) => a.anim === "chestBump" && a.t0 >= from)
			.map((a) => ({ tr, a, P: floorSpotOf(tr, (a.t0 + a.t1) / 2) })),
	);
	for (const { tr, a, P } of all) {
		const there = all.some(
			(o) =>
				o.tr !== tr &&
				o.tr.team === tr.team &&
				Math.abs(o.a.t0 - a.t0) < 100 &&
				P &&
				o.P &&
				gap(P, o.P) <= BUMP_FAR,
		);
		if (!there) {
			tr.acts = tr.acts.filter((x) => x !== a);
		}
	}
};

// NOR A HAND AT WHAT IS NOT THERE. The same for a man reaching in, hacking at
// one or poking at the ball: put there by the director where it had the man or
// the ball he goes for, he swung at the air 9 to 44 ft from either, or with his
// back to the man a step behind him (12 in 52). So he goes at what is within
// reach of him as his hand gets there - the ball, then the man it is meant for,
// or else the nearest of them - turned to it, and not at all with nothing there.
const SWIPES = new Set<AnimName>(["hack", "reach", "poke"]);
// (His hand there this far through it.)
const SWIPE_AT = 0.45;
// A step and an arm from him, feet; a ball going by in the air he puts a hand
// out at from farther off.
const SWIPE_FAR = 5;
const GOES_BY = 8;
// (Already going at it, near enough.)
const SWIPE_SAME = 2;
export const noSwipesAtNothing = (
	tl: CourtTimeline,
	from = -Infinity,
): void => {
	const men = [...tl.tracks.values()].filter((x) => x.pid >= 0);
	for (const tr of men) {
		if (!tr.acts.some((a) => SWIPES.has(a.anim) && a.t0 >= from)) {
			continue;
		}
		tr.acts = tr.acts.filter((a) => {
			if (!SWIPES.has(a.anim) || a.t0 < from) {
				return true;
			}
			const t = a.t0 + (a.t1 - a.t0) * SWIPE_AT;
			const P = floorSpotOf(tr, t);
			if (!P) {
				return true;
			}
			const far = (q: Pt) => Math.hypot(q.x - P.x, q.y - P.y);
			// (A foul: the man it is on.)
			const fouled = a.onto && tl.tracks.get(a.onto.pid);
			const on = fouled && floorSpotOf(fouled, a.onto!.t);
			if (on && far(on) <= SWIPE_FAR) {
				a.look = on;
				return true;
			}
			// (The ball: a man of theirs with it, or where it is loose.)
			const seg = tl.ball.findLast((s) => s.t0 <= t);
			const has = seg?.kind === "hold" ? tl.tracks.get(seg.pid) : undefined;
			const theirs = has && has.team !== tr.team ? has : undefined;
			let ball: Pt | undefined = theirs && floorSpotOf(theirs, t);
			let most = SWIPE_FAR;
			if (seg && !has) {
				const e = (x: { pid: number } | Pt): Pt | undefined => {
					if (!("pid" in x)) {
						return x;
					}
					const o = tl.tracks.get(x.pid);
					return o && floorSpotOf(o, t);
				};
				if (seg.kind === "rest") {
					ball = seg.at;
				} else if (seg.kind === "bounce" || seg.kind === "fly") {
					const p = e(seg.from);
					const q = e(seg.to);
					const u = Math.min(
						1,
						Math.max(0, (t - seg.t0) / Math.max(1, seg.t1 - seg.t0)),
					);
					ball =
						p && q
							? { x: p.x + (q.x - p.x) * u, y: p.y + (q.y - p.y) * u }
							: undefined;
					most = GOES_BY;
				}
			}
			if (ball && far(ball) <= most) {
				if (theirs && a.look && gap(a.look, ball) > SWIPE_SAME) {
					a.look = ball;
				}
				return true;
			}
			let near: Pt | undefined;
			for (const o of men) {
				const q = o.team === tr.team ? undefined : floorSpotOf(o, t);
				if (q && far(q) <= SWIPE_FAR && (!near || far(q) < far(near))) {
					near = q;
				}
			}
			if (!near) {
				return false;
			}
			if (a.look && gap(a.look, near) > SWIPE_SAME) {
				a.look = near;
			}
			return true;
		});
	}
};
