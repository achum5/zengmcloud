// BACK TO THE BASKET. A man with the ball down by the lane, his man between
// him and the rim, turns his back to him and goes to work: settles his weight
// into him, bumps him back a dribble at a time - the man giving ground, then
// leaning back into it - and off the last of them turns into his shot: over a
// shoulder into the hook or the turnaround, a shoulder shown one way first, a
// long step round him to the rim, a spin off his chest, a fake and under his
// arm. Or, nothing there, he turns and gives it up.
//
// Nobody's play is changed. Who had the ball there, when it came to him, when
// he went up or gave it up, from where, and what came of it are the game's;
// this is how the two of them spent the time between - where a man spent it
// near the basket with his man on him, and it is his way of playing. How often
// that is, is today's game: in 2015-16's NBA tracking 6.6 times a game a man
// backed his man down a dribble and more - from 13.9 feet out to 9.4, over 2.5
// seconds, a bounce every .7 of one and 1.4 feet for each, his man 2.2 feet off
// him, and up 3.2 feet on from there .8 seconds later (35 games) - and in
// 2025-26 there are 4 post-ups in a hundred trips.

import { apart } from "./apart.ts";
import { BACK_MS, TURN_OUT } from "./backed.ts";
import type { Act, BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import {
	beatsAt,
	beatTime,
	crossHand,
	crossMs,
	dribbleStart,
} from "./dribbleClock.ts";
import { airIn, forgetTurns, runSpotOf, turnedTo } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, rimX } from "./geometry.ts";
import { isLefty } from "./lefty.ts";
import { weighs } from "./heavy.ts";
import { layRuns, TICK } from "./poster.ts";
import type { Hand } from "./poses.ts";
import { type Level, postsOn } from "./learned/postUp.ts";
import type { RatingKey } from "./ratings.ts";
import { COUNT, toLeaveLane } from "./rules.ts";
import { hash01 } from "./hash01.ts";
import { wrapAngle } from "./turnCurve.ts";

// Down there: no further from the rim than this (feet) from the start of it,
// nor nearer as he starts.
const FAR = 17;
const NEAR = 4.5;
// His man on him: no further off than this as it starts (feet).
const MAN = 5.5;
// How long he is at it, all told (ms).
const LONGEST = 4200;
// Settling with it before he goes to work (ms): caught there, or on his
// dribble already.
const SETTLE = { caught: 440, bouncing: 160 };
// A bump: each this long or near it (ms), no quicker; how fast he can back a
// man down over them (feet a second, a weak and a strong one).
const BUMP = 700;
const BUMP_LEAST = 520;
const BACKS: [number, number] = [1.9, 3];
// (So many pounds heavier than the man behind him, as good as all the strength
// there is.)
const OUTWEIGHS = 100;
// Their middles this far apart, him set against him (feet), and as he hits
// him.
const GAP = 1.95;
const HIT = 0.28;
// Round this far from facing the rim, his ball side the far one, and round
// into him with his shoulder as he bumps him (radians).
const DEG = Math.PI / 180;
const BACK = 148 * DEG;
const SHOULDER = 16 * DEG;

const smooth = (u: number): number =>
	u <= 0 ? 0 : u >= 1 ? 1 : u * u * u * (u * (u * 6 - 15) + 10);
const ease = (u: number): number =>
	u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u);
const clamp = (x: number, a: number, b: number): number =>
	Math.max(a, Math.min(b, x));
const len = (p: Pt): number => Math.sqrt(p.x * p.x + p.y * p.y);

export type Turning =
	| "hook"
	| "fadeaway"
	| "dropStep"
	| "spin"
	| "upUnder"
	| "kick";
export type Posted = {
	pid: number;
	man: number;
	t0: number;
	// (Turning into it, and up - or giving it up.)
	turns: number;
	t1: number;
	how: Turning;
	// (A shoulder shown the other way first.)
	fake: boolean;
	bumps: number;
};

// How long each takes from the last bump to going up (ms), and where he is as
// he starts it from where he goes up: so much further out, and so much over to
// the side he comes from (feet).
const MOVES: Record<Turning, { ms: number; out: number; over: number }> = {
	hook: { ms: 620, out: 0.7, over: 1.9 },
	fadeaway: { ms: 640, out: -1, over: 1 },
	dropStep: { ms: 720, out: 2.5, over: 1.5 },
	spin: { ms: 760, out: 2.4, over: 1.6 },
	upUnder: { ms: 1200, out: 1.55, over: 1 },
	kick: { ms: 420, out: 0, over: 0 },
};
const FAKE_MS = 420;
// (So much of each bump's ground a little at a time, before it and after.)
const CREEPS = 0.4;
// Pulling up as he starts it, no harder than this (feet a second, a second),
// and never off a run (feet a second); going up out of it no quicker.
const BRAKES = 17;
const RUNNING = 9;
// His back turned to him over so long for each radian of it (ms), and never
// quicker than this.
const ROUND = { ms: 250, least: 180 };
// (No quicker than this into any of it, feet a second.)
const INTO = 7;
// (Off his pivot foot, no further than this, feet.)
const PIVOTS = 1.8;

const RISES = /^(layup|powerLayup|dunk|tomahawk|windmill|finger|reverse)/;
const JUMPERS = /^(shoot|fade|setShot)/;
const HOOKS = /^hook/;
const WHISTLE =
	/^(pf|ft|missFt|sub|timeout|endOfPeriod|outOfBounds|heldBall|tov|gameOver)/;
const HOLDS_HIM = /^(block|swat|chaseDown|steal|strip|fall|takeCharge|offFeet)/;

type Touch = {
	tr: Track;
	// (His pieces of the ball: the first and the last.)
	i: number;
	j: number;
	out: number;
	act: Act | undefined;
	shot: boolean;
	up: number;
};
const touches = (tl: CourtTimeline, from: number): Touch[] => {
	const out: Touch[] = [];
	const B = tl.ball;
	for (let i = 0; i < B.length; i++) {
		const s = B[i]!;
		if (s.kind !== "hold") {
			continue;
		}
		let j = i;
		for (;;) {
			const n = B[j + 1];
			if (n?.kind !== "hold" || n.pid !== s.pid) {
				break;
			}
			j++;
		}
		const f = B[j + 1];
		const tr = tl.tracks.get(s.pid);
		if (
			tr &&
			s.t0 >= from &&
			f?.kind === "fly" &&
			"pid" in f.from &&
			f.from.pid === s.pid &&
			!f.dead
		) {
			const shot = !("pid" in f.to);
			const act = tr.acts.findLast(
				(a) => a.t0 <= f.t0 && a.t1 >= f.t0 - 100 && a.t0 > s.t0,
			);
			out.push({ tr, i, j, out: f.t0, act, shot, up: act?.t0 ?? f.t0 - 260 });
		}
		i = j;
	}
	return out;
};

// WHAT HE GOES INTO, by what he ends up doing there: the shot is the game's.
const turningInto = (
	q: Touch,
	level: Level,
	help: number,
	draw: number,
): { how: Turning; fake: boolean } | undefined => {
	const pid = q.tr.pid;
	const L = (...k: RatingKey[]) => level(pid, k) ?? 0.4;
	const wise = L("oiq", "ins");
	const fake = draw < 0.12 + 0.4 * wise;
	const anim = q.act?.anim ?? "";
	if (!q.shot) {
		return { how: "kick", fake: false };
	}
	if (HOOKS.test(anim)) {
		return { how: "hook", fake };
	}
	if (JUMPERS.test(anim)) {
		return { how: "fadeaway", fake };
	}
	if (!RISES.test(anim)) {
		return undefined;
	}
	// (Quick on his feet, off his chest and round him; a shot of his own to
	// respect, and the head for it, up with it and under him; or the long step
	// by him, as big men have it. Help there at the rim, no fake holds it.)
	const spin = 0.35 + 0.9 * L("spd", "drb");
	const under = help < 6 ? 0.1 : 0.15 + 0.7 * L("oiq", "fg");
	const step = 0.7 + 0.6 * L("stre", "ins");
	const x = draw * (spin + under + step);
	return {
		how: x < step ? "dropStep" : x < step + spin ? "spin" : "upUnder",
		fake: false,
	};
};

export const backToTheBasket = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): Posted[] => {
	const out: Posted[] = [];
	// (From the last back: each lays its own pieces of the ball.)
	for (const q of touches(tl, from).reverse()) {
		const p = posted(tl, q, level, upTo);
		if (p) {
			out.push(p);
		}
	}
	return out;
};

const at0: Pt = { x: 0, y: 0 };
const goingAt = (tr: Track, t: number): Pt => {
	const a = runSpotOf(tr, t - 40);
	const b = runSpotOf(tr, t + 40);
	return { x: (b.x - a.x) / 0.08, y: (b.y - a.y) / 0.08 };
};
const shownAt = (tr: Track, t: number): boolean => {
	let on = false;
	for (const [at, is] of tr.shown) {
		if (at > t) {
			break;
		}
		on = is;
	}
	return on;
};

// HOW MUCH HE IS ONE TO, and here: him and the man on him (postUp.ts) - and
// what he ends up doing (a hook is gone into off a man's chest, a fadeaway
// mostly).
const MOST = 0.85;
const oneTo = (
	level: Level,
	pid: number,
	man: number,
	anim: string,
): number => {
	const ends = HOOKS.test(anim) ? 0.45 : /^fade/.test(anim) ? 0.2 : 0;
	return clamp(postsOn(level, pid, man) + ends, 0, MOST);
};

// AND WHERE THERE IS ROOM FOR IT. A man thrown it to post up goes to work, the
// floor cleared for him (postUp.ts). Anybody else who has it down there with
// his man on him does where NBA men did, not where our holds happen to have him:
// of 458 of theirs (81 games of tracking) 3 in 100 had a mate within 10 ft of
// him over the first half of it, and the nearest help was 10 ft off; of ours, 45,
// and 7 - drives and catches in a crowd, most of them. So `odds` of it go by how
// much likelier theirs were to have the nearest mate, the second and the nearest
// help that far off (feet, no further than ROOM.far counted) than ours. (Who
// passes out of there in the end was at it far likelier than who shoots it: a
// shot of a post-up is called one, a pass never, and NBA men passed out of 1.4
// a game.)
const ROOM = {
	by: [0.196, 0.146, 0.281],
	far: [24, 28, 14],
	less: 11.1,
	out: 7,
};
export const roomed = (one: number, off: number[], out = false): number => {
	if (one <= 0) {
		return 0;
	}
	let l = out ? -ROOM.out : -ROOM.less;
	for (const [k, by] of ROOM.by.entries()) {
		l += by * Math.min(ROOM.far[k]!, off[k] ?? ROOM.far[k]!);
	}
	const odds = (one / (1 - one)) * Math.exp(l);
	return odds / (1 + odds);
};

// SEALED FOR IT: caught with his man on him already, he had him on his back
// before it came - down wide, an arm on him, his other hand out where he wants
// the ball - as long as he has been set there (slower than this, feet a
// second; his man no further off than this, feet), and he turned to his work
// soon after the catch (ms).
const SEAL_BY = 700;
const SEALS = { pace: 2, near: 4, most: 1500, least: 380, till: 130 };
const seals = (
	tl: CourtTimeline,
	q: Touch,
	caught: number,
	man: Track,
): void => {
	const came = tl.ball[q.i - 1];
	if (came?.kind !== "fly" || came.dead || !("pid" in came.from)) {
		return;
	}
	const { tr } = q;
	const end = caught - SEALS.till;
	let t = end;
	while (
		t > caught - SEALS.most &&
		len(goingAt(tr, t - 50)) < SEALS.pace &&
		Math.hypot(
			runSpotOf(tr, t - 50).x - runSpotOf(man, t - 50).x,
			runSpotOf(tr, t - 50).y - runSpotOf(man, t - 50).y,
		) < SEALS.near
	) {
		t -= 50;
	}
	for (const a of tr.acts) {
		if (a.t0 < end && a.t1 > t) {
			t = a.t1;
		}
	}
	if (end - t < SEALS.least) {
		return;
	}
	const from = runSpotOf(tl.tracks.get(came.from.pid) ?? tr, came.t0);
	tr.acts.push({ t0: t, t1: end, anim: "postUp", look: from });
	tr.arms = tr.arms.filter((g) => g.t1 <= t || g.t0 >= end);
};

const posted = (
	tl: CourtTimeline,
	q: Touch,
	level: Level,
	upTo: number,
): Posted | undefined => {
	const { tr, up } = q;
	const pid = tr.pid;
	const caught = tl.ball[q.i]!.t0;
	if (up - caught < 1300 || up + 1500 > upTo) {
		return undefined;
	}
	const rim = { x: rimX(tr.team), y: COURT_H / 2 };
	const off = (P: Pt) => Math.hypot(P.x - rim.x, P.y - rim.y);
	const P1 = runSpotOf(tr, up);
	if (off(P1) > 15) {
		return undefined;
	}
	const whistled = tl.beats.some(
		(b) =>
			b.actionStart > caught - 700 &&
			b.actionStart < up - 50 &&
			WHISTLE.test(b.type),
	);
	if (whistled || tl.cuts.some((x) => x > caught - 200 && x < q.out + 200)) {
		return undefined;
	}
	// In down there with it, for good, from here.
	let t0 = up;
	while (
		t0 - 50 >= Math.max(caught + 120, up - LONGEST) &&
		off(runSpotOf(tr, t0 - 50)) <= FAR
	) {
		t0 -= 50;
	}
	// (His dribble picked up already: his feet are his, but no more of that.)
	let bounced = 0;
	for (let k = q.i; k <= q.j; k++) {
		const s = tl.ball[k]!;
		if (s.kind === "hold" && s.style !== "hold") {
			bounced = tl.ball[k + 1]!.t0;
		}
	}
	// His man: whoever of theirs is on him through it, and the nearest help.
	const near = (o: Track, t: number): number => {
		const P = runSpotOf(tr, t);
		const Q = runSpotOf(o, t);
		return Math.hypot(P.x - Q.x, P.y - Q.y);
	};
	let man: Track | undefined;
	let least = Infinity;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team || o.pid < 0 || !shownAt(o, up)) {
			continue;
		}
		let d = 0;
		for (let k = 0; k <= 6; k++) {
			d += near(o, t0 + ((up - t0) * k) / 6) / 7;
		}
		if (d < least) {
			least = d;
			man = o;
		}
	}
	if (!man || least > MAN) {
		return undefined;
	}
	// (The nearest mate, the second and the nearest help, over the first half.)
	const room = [0, 0, 0];
	for (const t of [t0, (t0 + up) / 2]) {
		const mates: number[] = [];
		let helper = Infinity;
		for (const o of tl.tracks.values()) {
			if (o.pid < 0 || o === tr || o === man || !shownAt(o, up)) {
				continue;
			}
			if (o.team === tr.team) {
				mates.push(near(o, t));
			} else {
				helper = Math.min(helper, near(o, t));
			}
		}
		mates.sort((a, b) => a - b);
		for (const [k, far] of ROOM.far.entries()) {
			room[k] =
				room[k]! + Math.min(far, (k < 2 ? mates[k] : helper) ?? far) / 2;
		}
	}
	const beat = Math.round(q.out / 7);
	// (A post-up, thrown to him for it: postUp.ts.)
	const forIt = tl.posts?.some(
		([who, t]) => who === pid && Math.abs(t - q.out) < 500,
	);
	if (
		!forIt &&
		hash01(pid * 31 + man.pid, beat) >
			roomed(oneTo(level, pid, man.pid, q.act?.anim ?? ""), room, !q.shot)
	) {
		return undefined;
	}
	if (
		man.acts.some(
			(a) =>
				a.t1 > t0 - 200 &&
				a.t0 < q.out + 300 &&
				(a.tap !== undefined || HOLDS_HIM.test(a.anim)),
		)
	) {
		return undefined;
	}
	let help = Infinity;
	let hx = 0;
	let hy = 0;
	for (const o of tl.tracks.values()) {
		if (o.team !== tr.team && o !== man && o.pid >= 0 && shownAt(o, up)) {
			const H = runSpotOf(o, up);
			const d = off(H);
			if (d < help) {
				help = d;
				hx = H.x;
				hy = H.y;
			}
		}
	}
	const into = turningInto(q, level, help, hash01(pid * 17 + 3, beat));
	if (!into) {
		return undefined;
	}
	let { fake, how } = into;

	// WHICH SHOULDER. `side` 1: his left shoulder comes round to the rim first,
	// the ball in his right hand on the far side of it (the way he is turned
	// goes down through +90 degrees from the rim's) - a right-hander's hook, and
	// most turnarounds; round him to the rim, the side with the room.
	const own: 1 | -1 = (q.act?.mirror ?? isLefty(pid)) ? -1 : 1;
	const o1 = off(P1) || 1;
	const U = { x: (P1.x - rim.x) / o1, y: (P1.y - rim.y) / o1 };
	// (Across from him, the way he faces at +90 degrees off the rim.)
	const S = { x: U.y, y: -U.x };
	let side = own;
	if (how === "dropStep" || how === "upUnder" || how === "spin") {
		const P = runSpotOf(tr, Math.max(t0, up - 1500));
		const came = (P1.x - P.x) * S.x + (P1.y - P.y) * S.y;
		const helps = (hx - rim.x) * S.x + (hy - rim.y) * S.y;
		const to = came * 0.5 - (help < 8 ? helps * 0.4 : 0);
		side = to >= 0 ? 1 : -1;
	} else if (how === "fadeaway" && hash01(pid + 5, beat) < 0.3) {
		side = own === 1 ? -1 : 1;
	}
	// (Off his chest the other way round: his back to him all the way.)
	const turnsBy: 1 | -1 = how === "spin" ? (side === 1 ? -1 : 1) : side;

	// WHERE HE STARTS IT FROM, and from where and when he backs him down to
	// there: the latest of the trip he can, and no more than a man can.
	let M = MOVES[how];
	const lifts = q.act && airIn(q.act)?.[0];
	const rises = lifts === undefined ? P1 : runSpotOf(tr, lifts);
	const wants = (ms: number) => ({
		x: P1.x + U.x * M.out - S.x * side * M.over * Math.min(1, ms / M.ms),
		y: P1.y + U.y * M.out - S.y * side * M.over * Math.min(1, ms / M.ms),
	});
	const backs =
		BACKS[0] +
		(BACKS[1] - BACKS[0]) *
			clamp(
				(level(pid, ["stre"]) ?? 0.4) +
					(weighs(tl, pid) - weighs(tl, man.pid)) / OUTWEIGHS,
				0,
				1,
			);
	let ms = M.ms + (fake ? FAKE_MS : 0);
	let S0 = at0;
	let V0 = at0;
	let brakes = 0;
	let P0 = at0;
	let Q = at0;
	let set = 0;
	let turns = 0;
	let found = false;
	const base = rim.x > COURT_W / 2 ? COURT_W : 0;
	const inLane = (P: Pt) => toLeaveLane(Math.abs(P.x - base), P.y) > 0;
	// (How long he is in there all told (ms), started at t, backed down from P0
	// to Q.)
	const inThere = (t: number): number => {
		let from = t;
		if (inLane(P0)) {
			while (up - from <= LONGEST && inLane(runSpotOf(tr, from - 50))) {
				from -= 50;
			}
		} else {
			from = turns;
			for (let k = 0; k < 10; k++) {
				const u = k / 10;
				if (
					inLane({ x: P0.x + (Q.x - P0.x) * u, y: P0.y + (Q.y - P0.y) * u })
				) {
					from = set + (turns - set) * u;
					break;
				}
			}
		}
		let till = up;
		while (
			how === "kick" &&
			till - from <= LONGEST &&
			inLane(runSpotOf(tr, till))
		) {
			till += 50;
		}
		return till - from;
	};
	apart(() => {
		for (let t = t0; ; t += 60) {
			if (up - t < 1200) {
				// (No time for the fake, or too far off for the one step: without.)
				if (!fake && how !== "upUnder") {
					break;
				}
				fake = false;
				how = how === "upUnder" ? "dropStep" : how;
				M = MOVES[how];
				ms = M.ms;
				t = t0 - 60;
				continue;
			}
			S0 = runSpotOf(tr, t);
			V0 = goingAt(tr, t);
			const pace = len(V0);
			const r0 = off(S0);
			if (r0 < NEAR || pace > RUNNING || near(man, t) > MAN) {
				continue;
			}
			// (Where he pulls up, coming in there.)
			brakes = pace / BRAKES;
			P0 = {
				x: S0.x + (V0.x * brakes) / 2,
				y: S0.y + (V0.y * brakes) / 2,
			};
			set =
				t +
				Math.max(
					brakes * 1000,
					t - caught < 400 && bounced === 0 ? SETTLE.caught : SETTLE.bouncing,
				);
			turns = up - ms;
			if (turns - set < 400) {
				continue;
			}
			Q = wants(ms);
			if (how === "upUnder") {
				// (Under him on the one step till he is up off the floor.)
				const d = Math.hypot(Q.x - rises.x, Q.y - rises.y);
				const k = Math.min(1, PIVOTS / Math.max(PIVOTS, d));
				Q = {
					x: rises.x + (Q.x - rises.x) * k,
					y: rises.y + (Q.y - rises.y) * k,
				};
			}
			// (No further in than that, coming from here; and never backed away.)
			const far = Math.hypot(Q.x - P0.x, Q.y - P0.y);
			const can = (backs * (turns - set)) / 1000 + 0.4;
			if (far > can) {
				Q = {
					x: Q.x + ((P0.x - Q.x) * (far - can)) / far,
					y: Q.y + ((P0.y - Q.y) * (far - can)) / far,
				};
			}
			const left =
				how === "upUnder"
					? Math.hypot(rises.x - Q.x, rises.y - Q.y)
					: Math.hypot(P1.x - Q.x, P1.y - Q.y);
			const most = how === "upUnder" ? PIVOTS + 0.05 : (INTO * M.ms) / 1000;
			if (left > most || off(Q) > r0 + 1) {
				continue;
			}
			// (THREE SECONDS (rules.ts): in the lane no longer than that by when he
			// goes up - or gives it up and is out of there. Started later, else.)
			if (inThere(t) > COUNT * 100) {
				continue;
			}
			t0 = t;
			found = true;
			break;
		}
	});
	if (!found) {
		return undefined;
	}
	const used = bounced > 0 && bounced < t0 + 100;
	const goes = Math.hypot(Q.x - P0.x, Q.y - P0.y);
	if (used && goes > 1.6) {
		return undefined;
	}

	// THE BUMPS, a dribble each.
	const bumps = Math.max(
		1,
		Math.floor(
			(turns - set) / Math.max(BUMP_LEAST, Math.min(BUMP, turns - set)),
		),
	);
	const each = (turns - set) / bumps;
	// (How far into him: gathers himself, drives back, and is still.)
	const drive = (u: number) => ease((u - 0.22) / 0.5);
	const hits = (u: number) =>
		u < 0.22 || u > 0.95
			? 0
			: ease((u - 0.22) / 0.2) * (1 - ease((u - 0.5) / 0.45));
	const bumpAt = (t: number): number => {
		if (t <= set || t >= turns) {
			return 0;
		}
		return hits(((t - set) / each) % 1);
	};
	const backing = (t: number): number => {
		if (t <= set) {
			return 0;
		}
		if (t >= turns) {
			return 1;
		}
		const f = (t - set) / each;
		const k = Math.floor(f);
		// (Never quite still between them: his feet working under him.)
		return (k + (f - k) * CREEPS + drive(f - k) * (1 - CREEPS)) / bumps;
	};
	// Into it: by a way round him.
	const ahead = up - turns;
	const stays =
		how === "upUnder" ? 0.55 : fake ? FAKE_MS / ahead : how === "kick" ? 1 : 0;
	const P2 = runSpotOf(tr, up + 80);
	const V1 = { x: (P2.x - P1.x) / 0.08, y: (P2.y - P1.y) / 0.08 };
	const curve =
		how === "dropStep" || how === "spin" ? 0.9 : how === "upUnder" ? 0.3 : 0;
	// (Up at the pace he goes up at, as near as he gets to it in the time.)
	const into1 = (ahead * (1 - stays)) / 1000;
	const v1 = Math.min(1, INTO / Math.max(0.1, len(V1))) * into1;
	const turning = (t: number): number => clamp((t - turns) / ahead, 0, 1);
	const way = (t: number): Pt => {
		let P: Pt;
		if (t < turns || stays >= 1) {
			const k = backing(t);
			P = { x: P0.x + (Q.x - P0.x) * k, y: P0.y + (Q.y - P0.y) * k };
			// (Coming in there, he pulls up.)
			const left = brakes - Math.max(0, t - t0) / 1000;
			if (left > 0) {
				const c = (left * left) / (2 * brakes);
				P.x -= V0.x * c;
				P.y -= V0.y * c;
			}
		} else {
			const u = clamp((turning(t) - stays) / (1 - stays), 0, 1);
			// (Off the floor at none, up at the pace he had there - round him.)
			const k = u * u * (3 - 2 * u);
			const g = u * u * (u - 1) * v1;
			const o = 16 * u * u * (1 - u) * (1 - u) * curve * side;
			P = {
				x: Q.x + (P1.x - Q.x) * k + V1.x * g + S.x * o,
				y: Q.y + (P1.y - Q.y) * k + V1.y * g + S.y * o,
			};
		}
		if (stays >= 1 && t > turns) {
			const k = smooth((t - turns) / ahead);
			P = { x: P.x + (P1.x - Q.x) * k, y: P.y + (P1.y - Q.y) * k };
		}
		return P;
	};
	const toRim = (P: Pt) => Math.atan2(rim.y - P.y, rim.x - P.x);

	// HOW HE IS TURNED.
	const hand: 1 | -1 = how === "spin" ? turnsBy : side;
	const sits = BACK * hand;
	// (All the way round to facing it: down through his front, or round his
	// back - from the way he is told it.)
	const faces = hand === turnsBy && how !== "spin" ? 0 : hand * 2 * Math.PI;
	const relAt = (t: number): number => {
		if (t < turns) {
			return sits + hand * SHOULDER * bumpAt(t);
		}
		const u = turning(t);
		if (how === "kick") {
			return sits;
		}
		if (how === "upUnder") {
			// (Round to him to shoot it, and by him.)
			return sits + (faces - sits) * ease(u / 0.32);
		}
		if (fake) {
			const f = stays;
			// (A shoulder shown him the other way: a look over it, and back.)
			const shows =
				u < f
					? ease(u / (f * 0.45)) * (1 - ease((u - f * 0.55) / (f * 0.45)))
					: 0;
			return (
				sits +
				hand * 34 * DEG * shows +
				(faces - sits) * ease((u - f) / (1 - f))
			);
		}
		return sits + (faces - sits) * ease(u / 0.95);
	};
	// (From how he is turned as he starts, the short way round.)
	const was0 = wrapAngle(turnedTo(tl, tr, t0) - toRim(S0) - sits);
	const rounds = Math.max(ROUND.least, Math.abs(was0) * ROUND.ms);
	const n = Math.max(2, Math.ceil((up + TURN_OUT - t0) / BACK_MS) + 1);
	const yaw: number[] = [];
	for (let k = 0; k < n; k++) {
		const t = Math.min(up, t0 + k * BACK_MS);
		yaw.push(toRim(way(t)) + relAt(t) + was0 * (1 - ease((t - t0) / rounds)));
	}
	for (let k = 1; k < n; k++) {
		// (One going on from the next: the rim's bearing never jumps.)
		yaw[k] = yaw[k - 1]! + wrapAngle(yaw[k]! - yaw[k - 1]!);
	}

	// HIS MAN: up on his back between him and the rim, giving ground as he is
	// driven back and leaning in again, a beat behind him as he turns - then on
	// with what he was going to do.
	const G0 = runSpotOf(man, t0 - 400);
	const gv = goingAt(man, t0 - 400);
	const wasMan: Track = { ...man, moves: man.moves };
	const bites = how === "upUnder";
	const wantsHim = (t: number): Pt => {
		const late = t > turns ? Math.min(bites ? 420 : 240, t - turns) : 0;
		const P = way(clamp(t - late, t0, up));
		const r = off(P) || 1;
		const gap = GAP - HIT * bumpAt(t) + (t > turns && !curve ? 0.35 : 0);
		const lean = 0.35 * hand;
		return {
			x: P.x - ((P.x - rim.x) / r) * gap + S.x * lean,
			y: P.y - ((P.y - rim.y) / r) * gap + S.y * lean,
		};
	};
	const G: Pt[] = [G0];
	let gx = G0.x;
	let gy = G0.y;
	let vx = gv.x;
	let vy = gv.y;
	const start = t0 - 400;
	let till = up + 2600;
	const W = 8;
	for (let t = start + TICK; t <= up + 2600; t += TICK) {
		const h = TICK / 1000;
		const A = runSpotOf(wasMan, t);
		const A0 = runSpotOf(wasMan, t - TICK);
		const a = t < t0 ? ease((t - start) / 400) : 1 - ease((t - up) / 500);
		const B = wantsHim(Math.max(t0, Math.min(up, t)));
		const B0 = wantsHim(Math.max(t0, Math.min(up, t - TICK)));
		const X = { x: A.x + (B.x - A.x) * a, y: A.y + (B.y - A.y) * a };
		const vX = {
			x: ((A.x - A0.x) * (1 - a) + (B.x - B0.x) * a) / h,
			y: ((A.y - A0.y) * (1 - a) + (B.y - B0.y) * a) / h,
		};
		vx += (W * W * (X.x - gx) + 2 * W * (vX.x - vx)) * h;
		vy += (W * W * (X.y - gy) + 2 * W * (vX.y - vy)) * h;
		const v = Math.hypot(vx, vy);
		const top = Math.max(15, len(vX) + 3);
		if (v > top) {
			vx *= top / v;
			vy *= top / v;
		}
		gx += vx * h;
		gy += vy * h;
		G.push({ x: gx, y: gy });
		if (t > up + 500 && Math.hypot(gx - A.x, gy - A.y) < 0.12) {
			till = t;
			break;
		}
	}
	if (till > upTo) {
		return undefined;
	}

	// Laid.
	layRuns(
		tr,
		t0,
		up,
		way,
		(v, t): Move["anim"] => (t < turns ? "post" : v < 6 ? "walk" : "run"),
		tl.cuts,
	);
	layRuns(
		man,
		start,
		till,
		(t) => {
			const f = clamp((t - start) / TICK, 0, G.length - 1);
			const k = Math.min(G.length - 2, Math.floor(f));
			const a = G[k]!;
			const b = G[k + 1]!;
			return { x: a.x + (b.x - a.x) * (f - k), y: a.y + (b.y - a.y) * (f - k) };
		},
		(v) => (v < 9 ? "slide" : "run"),
		tl.cuts,
	);
	const clear = (x: Track, a: number, b: number) => {
		x.acts = x.acts.flatMap((c) =>
			c === q.act || c.t1 <= a || c.t0 >= b
				? [c]
				: c.t0 < a - 150
					? [{ ...c, t1: a }]
					: [],
		);
		x.arms = x.arms.filter((g) => g.t1 <= a || g.t0 >= b);
	};
	clear(tr, t0, up);
	clear(man, t0 - 100, up - 60);
	if (bites) {
		const f0 = turns + ahead * 0.14;
		tr.acts.push({
			t0: f0,
			t1: turns + ahead * 0.68,
			anim: "shotFake",
			look: { x: rim.x, y: rim.y },
		});
		man.acts.push({
			t0: f0 + 150,
			t1: Math.min(up - 60, f0 + 780),
			anim: "contest",
			look: P1,
			jump: [0.2, 0.75, 0.55],
		});
		man.acts.sort((a, b) => a.t0 - b.t0);
	}
	if (t0 - caught < SEAL_BY) {
		seals(tl, q, caught, man);
	}
	tr.acts.sort((a, b) => a.t0 - b.t0);
	// THE BALL: his dribble goes with the bumps, off the hand away from his man
	// - and up into his hands off the last of them.
	const h: Hand = hand === 1 ? "R" : "L";
	const B = tl.ball;
	apart(() => {
		let at = q.i;
		while (at < q.j && B[at + 1]!.t0 < t0) {
			at++;
		}
		const last = B[at]!;
		const bouncing = last.kind === "hold" && last.style !== "hold";
		// (On his dribble already: on with it from the top of a bounce, in the
		// hand he has it in then.)
		let on = set;
		let had = h;
		if (bouncing) {
			if (last.style === "cross") {
				const ms = crossMs(last);
				on = last.t0 + Math.ceil((t0 - last.t0) / ms - 1e-6) * ms;
				had = crossHand(last, on + 1);
			} else {
				const from = dribbleStart(B, at);
				on = beatTime(B, from, Math.ceil(beatsAt(B, from, t0) - 1e-6));
			}
			if (!(on >= t0 && on < turns - each / 2)) {
				on = t0;
			}
		}
		const segs: BallSeg[] = [];
		for (let k = q.i; k <= q.j; k++) {
			const s = B[k]!;
			if (s.t0 < (bouncing ? on : t0)) {
				segs.push(s);
			}
		}
		if (!used) {
			if (bouncing || set - t0 < 120) {
				// (On his dribble already: on with it into the first of them.)
				const n = Math.max(1, Math.round((turns - on) / each));
				const rate = (n * 1000) / (turns - on);
				segs.push({
					kind: "hold",
					t0: on,
					pid,
					style: "dribble",
					hand: had,
					rate,
				});
				if (had !== h && n > 1) {
					// (Over to the far one on the first bounce.)
					const t = on + 1000 / rate;
					segs.push({
						kind: "hold",
						t0: t,
						pid,
						style: "dribble",
						hand: h,
						rate,
					});
				}
			} else {
				segs.push(
					{ kind: "hold", t0, pid, style: "hold" },
					{
						kind: "hold",
						t0: set,
						pid,
						style: "dribble",
						hand: h,
						rate: 1000 / each,
					},
				);
			}
		}
		segs.push({ kind: "hold", t0: used ? t0 : turns, pid, style: "hold" });
		B.splice(q.i, q.j - q.i + 1, ...segs);
		forgetTurns([tr, man]);
		// (From how he is turned coming in there - and round, by the end of it, to
		// how he is turned going up with it, or giving it up.)
		const end = yaw.length - 1;
		const comes = wrapAngle(turnedTo(tl, tr, t0) - yaw[0]!);
		const over = wrapAngle(turnedTo(tl, tr, up + TURN_OUT) - yaw[end]!);
		for (let k = 0; k <= end; k++) {
			const t = k * BACK_MS;
			yaw[k]! +=
				comes * (1 - ease(t / rounds)) + over * ease((t0 + t - turns) / ahead);
		}
		(tr.backs ??= []).push({ t0, t1: t0 + end * BACK_MS, yaw });
		tr.backs.sort((a, b) => a.t0 - b.t0);
		forgetTurns([tr]);
	});
	return { pid, man: man.pid, t0, turns, t1: up, how, fake, bumps };
};
