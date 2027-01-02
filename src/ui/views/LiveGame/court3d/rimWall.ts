import { GRAVITY } from "./bounce.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { CONTEST_REACH } from "./farContests.ts";
import { isJumperAnim } from "./jumpers.ts";
import { type AnimName, contestWith } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./hash01.ts";

// UP WITH HIM. Whoever of theirs is right there as a man finishes in close
// goes up with him: his arms up as the shooter gathers, off the floor about
// as he is, straight up with both hands high if he was set in the way. In
// game film (the 76ers and the Hornets, 2026-12-21) nearly every man within
// reach has his hands up by the time the ball goes, and three in four leave
// the floor. And at a jumper out on the floor, the man on the shooter or on
// his way out to him: a hand up at it as he gets there, off the floor and on
// by him if he is in time (that game and the Nuggets and the Clippers': 11 of
// the 13 jumpers with a man within some 8 feet had his hand up at it, 8 of
// them with him off the floor).
//
// Who that is, is settled here, once everybody is where he really ends up -
// not where the play was first laid out. The director gives men their
// contests as it goes (see wallUp), and what comes after moves them: a man
// it had a stride away ends up right under the ball, stood in his slide
// watching it, and one it had right there is off boxing out already. Out on
// the floor, six in ten men within six feet of a jumper never got a hand up.

const CONTESTS = new Set<AnimName>(["contest", "contestTwo", "contestFace"]);
// What he leaves till he is down again: his man is still going up.
const WAITS = new Set<AnimName>(["boxOut", "bump", "getOver"]);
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

// (And a jumper. A free throw, a "setShot", nobody goes up at; a heave is the
// director's.)
const isJumper = (anim: string): boolean =>
	anim.startsWith("shoot") || anim === "fadeOne" || isJumperAnim(anim);

// (Faded away from this far out (feet), a jumper too.)
const FADE_OUT = 10;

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
// OUT ON THE FLOOR. This near him (feet) at some moment of it, a hand goes up
// at it: HAND_NEAR of the time from HAND_SURE in, down to HAND_FAR of it from
// as far off as it ever does. And this near as he leaves the floor, up off it.
const HAND_FT = 8;
const HAND_SURE = 5.5;
// (On the run out at him it is on its way up from this far off.)
const HAND_FROM = 11.5;
const HAND_FAR = 0.5;
const HAND_NEAR = 0.84;
const LEAP_FT = 6.5;
// (Or he will be, going as he is, this much on, ms: no more than this, ft,
// farther off.)
const LEAP_ON = 250;
const LEAP_RUN = 4;
// (Only the one nearest it, or right there on him as well.)
const ON_HIM_FT = 4;
// The share who leave the floor (a poor defender, and that much more a sharp
// one), how high, and the arm on its way up this long before (ms): at a run,
// reached up at the ball as he comes.
const OUT_LEAP: [number, number] = [0.74, 0.22];
const OUT_FT = 0.55;
const OUT_BEFORE = 280;
// The latest he goes up at it, after it has gone, and has a hand up at it (ms).
const LEAP_LATE = 160;
// (And this much sooner than he would be, if his way is evener then, ms.)
const LEAP_EARLY = 100;
// (Off his best moment for it by this, ms, is as bad as his way turned or braked
// by 1 ft/s. The top of his leap, this long after the ball goes, ms.)
const LEAP_OFF = 40;
const LESS = 0.6;
const LEAP_TOP: [number, number] = [-70, 60];
const HAND_LATE = 330;
// Up in the air a man goes on as he was: his way there turned or braked more
// than this (ft/s) while he would be up, he stays on his feet.
const AIR_TURN = 4.5;
// Going by the shooter, he looks this far (ft) on past where he comes down.
const LOOK_ON = 5;
// (Looked at this often, ms, from this long before it goes.)
const LOOK_MS = 40;
const LOOK_FROM = 640;
// OUT AT THE BALL (see contestOnto in evaluate.ts), a hand goes from this far
// from the rim on (feet): any nearer, a man in the way goes straight up.
const AIM_FROM = 8;
// His hand is on its way up by this long before it is let go of (ms) if he is
// near enough by then, whenever he leaves the floor: a sharp defender's, and
// that much less a poor one's.
const HAND_BY: [number, number] = [480, 110];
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
	// (A jumper out on the floor; else in close.)
	out: boolean;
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
			(a.rim !== undefined || CLOSE.has(a.anim) || isJumper(a.anim)),
	);
	if (!by || !act) {
		return undefined;
	}
	const P = act.anim === "fade" ? floorSpotOf(by, s.t0) : undefined;
	const out =
		isJumper(act.anim) ||
		(P !== undefined && gone(P, act.look ?? s.to) >= FADE_OUT);
	return {
		by,
		release: s.t0,
		up: offFloorAt(act, s.t0),
		rim: act.rim?.at ?? act.look ?? s.to,
		dunk: act.rim !== undefined,
		lefty: act.mirror === true,
		out,
	};
};

// When and how one man goes up at one shot, if he does: off the floor (or his
// hand up) `at`, `high` feet, his arms on the way up `before` that.
type Up = { at: number; high: number; before: number; chasing: boolean };

// (Whether he has gone by him: behind him on his way to the rim.)
const isChasing = (P: Pt, S: Pt, rim: Pt): boolean => {
	const far = gone(rim, S) || 1;
	const ahead =
		((P.x - S.x) * (rim.x - S.x) + (P.y - S.y) * (rim.y - S.y)) / far;
	return ahead < -CHASING_FT;
};

const upInClose = (tr: Track, f: Finish, iq: number, jmp: number) => {
	const { by, release, up, rim, dunk } = f;
	const S = floorSpotOf(by, release);
	const P = floorSpotOf(tr, release);
	const S0 = floorSpotOf(by, up);
	const P0 = floorSpotOf(tr, up);
	if (!S || !P || !S0 || !P0) {
		return undefined;
	}
	const off = gone(P, S);
	if (off > STILL_FT || Math.min(off, gone(P0, S0)) > REACH_FT) {
		return undefined;
	}
	const beat = Math.round(release / 11);
	const hands = gone(S, rim) >= AIM_FROM ? HAND_NEAR : HANDS_UP;
	if (hash01(tr.pid * 7 + 3, beat) > hands) {
		return undefined;
	}
	const chasing = isChasing(P0, S0, rim);
	const share =
		(OFF_FLOOR[0] + OFF_FLOOR[1] * iq) *
		(chasing ? CHASING_SHARE : 1) *
		(dunk ? DUNK_SHARE : 1);
	const his = hash01(tr.pid * 7 + 2, beat);
	return {
		at: up + BEAT[0] + (BEAT[1] - BEAT[0]) * his + (1 - iq) * POOR_LATE,
		high:
			hash01(tr.pid * 7 + 1, beat) < share
				? UP_FT *
					(0.7 + 0.6 * jmp) *
					(0.8 + 0.35 * hash01(tr.pid * 7 + 4, beat))
				: HAND_UP_FT,
		before: ARMS_BEFORE,
		chasing,
	};
};

// (How fast he is going, by where he is this long either side of t, ft/s.)
const goingAt = (tr: Track, t: number): Pt | undefined => {
	const a = floorSpotOf(tr, t - LOOK_MS);
	const b = floorSpotOf(tr, t + LOOK_MS);
	const s = (2 * LOOK_MS) / 1000;
	return a && b && { x: (b.x - a.x) / s, y: (b.y - a.y) / s };
};

const upOut = (
	tr: Track,
	f: Finish,
	iq: number,
	jmp: number,
	nearest: boolean,
): Up | undefined => {
	const { by, release, up, rim } = f;
	const S = floorSpotOf(by, release);
	if (!S) {
		return undefined;
	}
	// (How near he gets, and when he is first near enough to reach up at it,
	// and to leap at it.)
	let near = Infinity;
	let hand: number | undefined;
	let leap: number | undefined;
	for (let t = release - LOOK_FROM; t <= release + HAND_LATE; t += LOOK_MS) {
		const P = floorSpotOf(tr, t);
		if (!P) {
			return undefined;
		}
		const d = gone(P, S);
		near = Math.min(near, d);
		if (d <= HAND_FROM) {
			hand ??= t;
		}
		if (leap === undefined && d <= LEAP_FT + LEAP_RUN) {
			// (On the run he goes up from farther off: he is there in the air.)
			const v = goingAt(tr, t);
			const on = LEAP_ON / 1000;
			if (
				d <= LEAP_FT ||
				(v && gone({ x: P.x + v.x * on, y: P.y + v.y * on }, S) <= LEAP_FT)
			) {
				leap = t;
			}
		}
	}
	if (hand === undefined || near > HAND_FT || (!nearest && near > ON_HIM_FT)) {
		return undefined;
	}
	// (Off the floor only from where he can get to it as it goes: see farContests.ts.)
	const then = floorSpotOf(tr, release);
	if (!then || gone(then, S) > CONTEST_REACH) {
		leap = undefined;
	}
	const beat = Math.round(release / 11);
	const off = Math.max(0, near - HAND_SURE) / (HAND_FT - HAND_SURE);
	if (hash01(tr.pid * 7 + 3, beat) > HAND_NEAR - (HAND_NEAR - HAND_FAR) * off) {
		return undefined;
	}
	const S0 = floorSpotOf(by, up) ?? S;
	const P0 = floorSpotOf(tr, up);
	const chasing = P0 !== undefined && isChasing(P0, S0, rim);
	const his = hash01(tr.pid * 7 + 2, beat);
	// (With him, or as he gets there.)
	const late = up + BEAT[0] + (BEAT[1] - BEAT[0]) * his + (1 - iq) * POOR_LATE;
	const by0 = release - HAND_BY[0] + HAND_BY[1] * (1 - iq);
	const share =
		(OUT_LEAP[0] + OUT_LEAP[1] * iq) * (chasing ? CHASING_SHARE : 1);
	if (leap !== undefined && hash01(tr.pid * 7 + 1, beat) < share) {
		const most =
			OUT_FT * (0.7 + 0.6 * jmp) * (0.8 + 0.35 * hash01(tr.pid * 7 + 4, beat));
		// (At the top of it as the ball goes, a poor defender a beat after - and
		// near then, off the floor where his way is straightest and most even
		// for as long as he is up: a man going up at a shot does it out of his
		// run, and pulls up or turns once he is down.)
		// (His way too uneven for all of that, a smaller hop.)
		const top = LEAP_TOP[0] + (LEAP_TOP[1] - LEAP_TOP[0]) * his;
		const last = release + LEAP_LATE;
		for (const high of [most, most * LESS, most * LESS * LESS]) {
			const air = airOf(high);
			const best = release + top + (1 - iq) * POOR_LATE - air / 2;
			let at: number | undefined;
			let least = Infinity;
			for (let t = Math.max(best - LEAP_EARLY, leap); t <= last; t += LOOK_MS) {
				const v0 = goingAt(tr, t);
				const v1 = goingAt(tr, t + air);
				const turn = v0 && v1 ? gone(v0, v1) : Infinity;
				const cost = turn + Math.abs(t - best) / LEAP_OFF;
				if (turn < AIR_TURN && cost < least) {
					least = cost;
					at = t;
				}
			}
			if (at !== undefined) {
				const before = Math.max(OUT_BEFORE, at - Math.max(by0, hand));
				return { at, high, before, chasing };
			}
		}
	}
	const from = Math.min(late - OUT_BEFORE, by0);
	return {
		at: Math.max(from, hand) + OUT_BEFORE,
		high: 0,
		before: OUT_BEFORE,
		chasing,
	};
};

// Where he looks, up at a jumper till t1: at the shooter - and on ahead past
// him, going by. A man on the run by him doesn't spin round to face him as he
// passes, and back again.
const lookOut = (tr: Track, S: Pt, release: number, t1: number): Pt => {
	const P = floorSpotOf(tr, release);
	const end = floorSpotOf(tr, t1);
	const v = goingAt(tr, release);
	const pace = v ? Math.hypot(v.x, v.y) : 0;
	if (P && end && v && pace > 0) {
		const on = (p: Pt) => ((p.x - S.x) * v.x + (p.y - S.y) * v.y) / pace;
		if (on(P) < 0 && on(end) > 0) {
			const far = (on(end) + LOOK_ON) / pace;
			return { x: S.x + v.x * far, y: S.y + v.y * far };
		}
	}
	return { x: S.x, y: S.y };
};

// One man at one shot.
const goUp = (
	tr: Track,
	f: Finish,
	level: (pid: number, keys: RatingKey[]) => number | undefined,
	nearest: boolean,
): void => {
	const { by: shooter, release, up, rim, lefty, out } = f;
	const S = floorSpotOf(shooter, release);
	const P = floorSpotOf(tr, release);
	if (!S || !P) {
		return;
	}
	const iq = level(tr.pid, ["diq"]) ?? 0.5;
	const jmp = level(tr.pid, ["jmp"]) ?? 0.5;
	// (Up at it already, or on his way down from it as it goes.)
	const old = tr.acts.filter(
		(a) => CONTESTS.has(a.anim) && a.t1 > release - 500 && a.t0 < release + 700,
	);
	const his = out ? upOut(tr, f, iq, jmp, nearest) : upInClose(tr, f, iq, jmp);
	if (!his) {
		// (Out on the floor, who does is settled here: a man laid out to go up
		// at it, who after all is not one to, stands and watches it.)
		if (out && old.length > 0) {
			tr.acts = tr.acts.filter((a) => !old.includes(a));
		}
		return;
	}
	const aim = gone(S, rim) >= AIM_FROM ? { aim: release } : undefined;
	if (
		!out &&
		old.some((a) => {
			const at = a.jump && a.t0 + a.jump[0] * (a.t1 - a.t0);
			return at !== undefined && at > up - 200 && at < up + 100;
		})
	) {
		tr.acts = tr.acts.map((a) => (old.includes(a) ? { ...a, ...aim } : a));
		return;
	}
	const beat = Math.round(release / 11);
	const { at, chasing } = his;
	let { high } = his;

	// Between whatever else he has to do: a foul, a block, the ball - those
	// are his to finish, and to get to.
	let t0 = at - his.before;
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
		high = air >= LEAST_AIR ? highIn(air) : out ? 0 : HAND_UP_FT;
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
		// (Set in the way, straight up with both. Out on the floor, each his own
		// way.)
		anim: out
			? contestWith(tr.pid)
			: !chasing && hash01(tr.pid * 7 + 5, beat) < 0.5
				? "contestTwo"
				: "contest",
		look: out ? lookOut(tr, S, release, t1) : { x: S.x, y: S.y },
		...(high > 0
			? {
					jump: [(at - t0) / D, (down - t0) / D, high] as [
						number,
						number,
						number,
					],
				}
			: {}),
		...(left ? { mirror: true as const } : {}),
		...aim,
	});
	acts.sort((a, b) => a.t0 - b.t0);
	tr.acts = acts;
};

// Every shot from `from` on. (`level`: how much of a rating a man
// has, 0 to 1, if he is rated.)
export const upAtTheShot = (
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
		const S = f.out ? floorSpotOf(f.by, f.release) : undefined;
		let nearest: Track | undefined;
		let least = Infinity;
		for (const tr of tl.tracks.values()) {
			const P =
				S && tr.team !== f.by.team && tr.pid >= 0
					? floorSpotOf(tr, f.release)
					: undefined;
			if (P && gone(P, S!) < least) {
				least = gone(P, S!);
				nearest = tr;
			}
		}
		for (const tr of tl.tracks.values()) {
			if (tr.team !== f.by.team && tr.pid >= 0) {
				goUp(tr, f, level, tr === nearest);
			}
		}
	}
};
