import { GRAVITY } from "./bounce.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

// UP WITH HIM AT THE RIM. Whoever of theirs is right there as a man finishes
// in close goes up with him: his arms up as the shooter gathers, off the
// floor about as he is, straight up with both hands high if he was set in
// the way. In game film (the 76ers and the Hornets, 2026-12-21) nearly every
// man within reach has his hands up by the time the ball goes, and three in
// four leave the floor.
//
// Who that is, is settled here, once everybody is where he really ends up -
// not where the play was first laid out. The director gives men their
// contests as it goes (see wallUp), and what comes after moves them: a man
// it had a stride away ends up right under the ball, stood in his slide
// watching it, and one it had right there is off boxing out already.

const CONTESTS = new Set<AnimName>(["contest", "contestTwo", "contestFace"]);
// What he leaves till he is down again: his man is still going up.
const WAITS = new Set<AnimName>(["boxOut", "bump"]);
const CLOSE = new Set<AnimName>([
	"layup",
	"fingerRoll",
	"layupClutch",
	"layupHop",
	"powerLayup",
	"scoop",
	"reverseLayup",
	"floater",
	"hook",
	"fade",
]);

// Within reach of him: this near (feet) as he leaves the floor or lets it
// go, and no further than this as he lets it go.
const REACH_FT = 4.5;
const STILL_FT = 5.5;
// Behind him by this much (feet, along his way to the rim), he is chasing.
const CHASING_FT = 1;
// The share of men who get a hand up, and who leave the floor to do it: a
// poor defender's, and that much more a sharp one's. Chasing, or with a dunk
// coming down on them, fewer.
const HANDS_UP = 0.95;
const OFF_FLOOR: [number, number] = [0.62, 0.3];
const CHASING_SHARE = 0.75;
const DUNK_SHARE = 0.85;
// Off the floor about as he is, from this long before him to this long after
// (ms), and a poor defender up to this much later.
const BEAT: [number, number] = [-20, 90];
const POOR_LATE = 100;
// As high as a man gets going up without a run at it (feet), what his legs
// make of it, and how much one jump differs from the next.
const UP_FT = 1.45;
const HAND_UP_FT = 0.15;
// His arms are on their way up this long before he leaves the floor, and
// down again this long after he lands (ms).
const ARMS_BEFORE = 220;
const ARMS_AFTER = 180;
// The ball this far to the side of the shooter's middle (feet).
const BALL_ASIDE = 0.7;
// Not worth it in less than this (ms): off the floor, or at all.
const LEAST_AIR = 330;
const LEAST = 350;
// What is left of a box-out after, to be worth going back to (ms).
const LEAST_LEFT = 300;

const gone = (a: Pt, b: Pt): number => {
	const dx = a.x - b.x;
	const dy = a.y - b.y;
	return Math.sqrt(dx * dx + dy * dy);
};
// (How long a jump that high is off the floor, ms, and back.)
const airOf = (ft: number): number => 2000 * Math.sqrt((2 * ft) / GRAVITY);
const highIn = (ms: number): number =>
	(GRAVITY * (ms / 1000) * (ms / 1000)) / 8;

// When the shooter leaves the floor.
const offFloorAt = (a: Act, release: number): number => {
	const D = a.t1 - a.t0;
	let at = release - 340;
	if (a.jump) {
		at = a.t0 + a.jump[0] * D;
	} else if (a.zKeys) {
		for (const [u, z] of a.zKeys) {
			const t = a.t0 + u * D;
			if (t >= release) {
				break;
			}
			if (z < 0.05) {
				at = t;
			}
		}
	}
	return Math.max(release - 650, Math.min(release - 100, at));
};

type Finish = {
	by: Track;
	release: number;
	up: number;
	rim: Pt;
	dunk: boolean;
	lefty: boolean;
};
const finishOf = (tl: CourtTimeline, s: BallSeg): Finish | undefined => {
	if (s.kind !== "fly" || s.dead || !("pid" in s.from) || "pid" in s.to) {
		return undefined;
	}
	const by = tl.tracks.get(s.from.pid);
	const act = by?.acts.find(
		(a) =>
			a.t0 <= s.t0 &&
			a.t1 >= s.t0 &&
			(a.rim !== undefined || CLOSE.has(a.anim)),
	);
	if (!by || !act) {
		return undefined;
	}
	return {
		by,
		release: s.t0,
		up: offFloorAt(act, s.t0),
		rim: act.rim?.at ?? act.look ?? s.to,
		dunk: act.rim !== undefined,
		lefty: act.mirror === true,
	};
};

// One man at one finish.
const goUp = (
	tr: Track,
	{ by: shooter, release, up, rim, dunk, lefty }: Finish,
	level: (pid: number, keys: RatingKey[]) => number | undefined,
): void => {
	const S = floorSpotOf(shooter, release);
	const P = floorSpotOf(tr, release);
	const S0 = floorSpotOf(shooter, up);
	const P0 = floorSpotOf(tr, up);
	if (!S || !P || !S0 || !P0) {
		return;
	}
	const off = gone(P, S);
	if (off > STILL_FT || Math.min(off, gone(P0, S0)) > REACH_FT) {
		return;
	}
	// (Already up at it, or on his way down from it as it goes.)
	const old = tr.acts.filter(
		(a) => CONTESTS.has(a.anim) && a.t1 > release - 500 && a.t0 < release + 700,
	);
	if (
		old.some((a) => {
			const at = a.jump && a.t0 + a.jump[0] * (a.t1 - a.t0);
			return at !== undefined && at > up - 200 && at < up + 100;
		})
	) {
		return;
	}

	const beat = Math.round(release / 11);
	const iq = level(tr.pid, ["diq"]) ?? 0.5;
	if (hash01(tr.pid * 7 + 3, beat) > HANDS_UP) {
		return;
	}
	const far = gone(rim, S0) || 1;
	const ahead =
		((P0.x - S0.x) * (rim.x - S0.x) + (P0.y - S0.y) * (rim.y - S0.y)) / far;
	const chasing = ahead < -CHASING_FT;
	const share =
		(OFF_FLOOR[0] + OFF_FLOOR[1] * iq) *
		(chasing ? CHASING_SHARE : 1) *
		(dunk ? DUNK_SHARE : 1);
	const jumps = hash01(tr.pid * 7 + 1, beat) < share;
	const his = hash01(tr.pid * 7 + 2, beat);
	const at = up + BEAT[0] + (BEAT[1] - BEAT[0]) * his + (1 - iq) * POOR_LATE;
	let high = jumps
		? UP_FT *
			(0.7 + 0.6 * (level(tr.pid, ["jmp"]) ?? 0.5)) *
			(0.8 + 0.35 * hash01(tr.pid * 7 + 4, beat))
		: HAND_UP_FT;

	// Between whatever else he has to do: a foul, a block, the ball - those
	// are his to finish, and to get to.
	let t0 = at - ARMS_BEFORE;
	let end = Infinity;
	for (const a of tr.acts) {
		if (CONTESTS.has(a.anim) || WAITS.has(a.anim) || a.t1 <= t0) {
			continue;
		}
		if (a.t0 <= release - 100) {
			// (Done in time to go up still, or not at all.)
			if (a.t1 > at - 80) {
				return;
			}
			t0 = a.t1;
		} else {
			end = Math.min(end, a.t0);
		}
	}
	if (at + airOf(high) + 40 > end) {
		const air = end - 40 - at;
		high = air >= LEAST_AIR ? highIn(air) : HAND_UP_FT;
	}
	const down = at + airOf(high);
	const t1 = Math.min(end, Math.max(down, release + 150) + ARMS_AFTER);
	if (t1 - t0 < LEAST || down > t1) {
		return;
	}

	const acts: Act[] = [];
	for (const a of tr.acts) {
		if (old.includes(a)) {
			continue;
		}
		if (!WAITS.has(a.anim) || a.t1 <= t0 || a.t0 >= t1) {
			acts.push(a);
			continue;
		}
		// (Up with him first, then round to put a body on somebody.)
		if (t0 - a.t0 >= LEAST_LEFT) {
			acts.push({ ...a, t1: t0 });
		}
		if (a.t1 - t1 >= LEAST_LEFT) {
			acts.push({ ...a, t0: t1 });
		}
	}
	const D = t1 - t0;
	// (The ball in the shooter's right hand, or his left: on this man's left
	// as he faces him, up with that hand.)
	const near = gone(rim, S) || 1;
	const k = (lefty ? -BALL_ASIDE : BALL_ASIDE) / near;
	const bx = S.x - (rim.y - S.y) * k - P.x;
	const by = S.y + (rim.x - S.x) * k - P.y;
	const left = (S.x - P.x) * by - (S.y - P.y) * bx < 0;
	acts.push({
		t0,
		t1,
		// (Set in the way, straight up with both.)
		anim:
			!chasing && hash01(tr.pid * 7 + 5, beat) < 0.5 ? "contestTwo" : "contest",
		look: { x: S.x, y: S.y },
		jump: [(at - t0) / D, (down - t0) / D, high],
		...(left ? { mirror: true as const } : {}),
	});
	acts.sort((a, b) => a.t0 - b.t0);
	tr.acts = acts;
};

// Every finish in close from `from` on. (`level`: how much of a rating a man
// has, 0 to 1, if he is rated.)
export const upAtTheRim = (
	tl: CourtTimeline,
	level: (pid: number, keys: RatingKey[]) => number | undefined,
	from = -Infinity,
): void => {
	for (const s of tl.ball) {
		if (s.t0 < from) {
			continue;
		}
		const f = finishOf(tl, s);
		if (!f) {
			continue;
		}
		for (const tr of tl.tracks.values()) {
			if (tr.team !== f.by.team && tr.pid >= 0) {
				goUp(tr, f, level);
			}
		}
	}
};
