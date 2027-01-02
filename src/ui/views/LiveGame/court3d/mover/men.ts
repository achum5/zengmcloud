import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import { baseOf, type Limb, type Skeleton, type V3 } from "../poses.ts";
import { clipFrom, clipTill } from "../withinShot.ts";
import { realHigh } from "../film/leaps.ts";
import { hash01 } from "../hash01.ts";
import {
	facingOf,
	type Lands,
	LEG,
	legTo,
	N3,
	rising,
	STAYS,
	toLength,
} from "./body.ts";
import {
	type Arms,
	ARMS_TOLD,
	armsAt,
	LOW_TOLD,
	lowOf,
	newArms,
	waysOf,
} from "./arms.ts";
import { type Bounced, topAt, WRIST_OVER } from "./bounces.ts";
import {
	type Contact,
	type Floor,
	FRAME_MS,
	framesIn,
	halfUp,
	lastNext,
	type Leap,
	LEAST,
	longer,
	newStretch,
	PAST,
	putFrame,
	type Reach,
	type Says,
	SEED_EACH,
	type Steps,
	stepsOf,
	type Stretch,
	TOLD_EACH,
	windowEnd,
	windowsLeft,
	windowStep,
} from "./mover.ts";
import type { FromBehind } from "./behindLine.ts";
import { CLEAR, clearOf, type InWay, nearestBy } from "./clearWay.ts";
import { FRAMES, type Net } from "./net.ts";
import { roundHimself } from "./roundHimself.ts";
import { legsOf, type Other, roundOthers } from "./roundOthers.ts";
import {
	catchesOf,
	fakedAt,
	oneHanded,
	onlyHolds,
	type Place,
	placeOf,
	placesOf,
	type Play,
	type Plays,
	linesOf,
	setAt,
	playsOf,
	laysIn,
	shoots,
} from "./plays.ts";
import { isUpAgainst, type Like, likeWhom, meetingOf } from "./upAgainst.ts";

// WHO MOVES BY HIMSELF, AND WHEN. A man without the ball, the ball live, with
// nothing of the game's own to do gets where the game wants him in a body that
// learned how (mover.ts) - as far as it was taught (see net.ts): to catch and throw,
// to dribble, to go to the rim, to be up against another man.
// He goes into it out of the game's own man and back out into him: the first and
// the last half second of each stretch are the game's, the network makes what
// comes between, so there is nothing to see of the one becoming the other.
//
// Worked out as the game is watched, a second or two ahead of the picture, in
// steps of a third of a millisecond (see ahead) - never as a game is staged,
// which knows nothing of it. Not there in time: the game's own man, as ever.

// What is asked of the game about a man (see evaluate.ts).
export type Game = {
	spot: (tl: CourtTimeline, tr: Track, t: number) => { x: number; y: number };
	yaw: (tl: CourtTimeline, tr: Track, t: number) => number;
	ball: (tl: CourtTimeline, t: number) => { x: number; y: number } | undefined;
	// (The ball dead, run through quick, or a break: when, in order.)
	off: (tl: CourtTimeline) => readonly (readonly [number, number])[];
	// Him as the game itself has him: a typical man's bones, how long his own
	// legs are, and where he and each point of him is on the floor.
	him: (
		tl: CourtTimeline,
		pid: number,
		t: number,
	) =>
		| {
				sk: Skeleton;
				on: (p: V3) => { x: number; y: number; z: number };
				down: readonly [boolean, boolean];
				// (How high his ankles are, standing.)
				ankle: number;
				leg: number;
		  }
		| undefined;
	// (And only which feet of his are down then, right and left, as `him` says: his
	// steps alone, a small part of what all of him takes.)
	feet?: (
		tl: CourtTimeline,
		pid: number,
		t: number,
	) => readonly [boolean, boolean] | undefined;
	// (Which way the game's own man faces then, right round in a spin of his and all:
	// `yaw` is only the way he means to.)
	faces?: (tl: CourtTimeline, tr: Track, t: number) => number;
	// How far off him the nearest other man on the floor is (feet).
	apart: (tl: CourtTimeline, tr: Track, t: number) => number;
	// (And where that man is.)
	beside?: (
		tl: CourtTimeline,
		tr: Track,
		t: number,
	) => { x: number; y: number } | undefined;
	// (The line he shoots a three from behind, his act: see behindLine.ts.)
	line?: (tl: CourtTimeline, tr: Track, a: Act) => FromBehind | undefined;
	// (Who that is.)
	nearest?: (tl: CourtTimeline, tr: Track, t: number) => Track | undefined;
	// (Everybody on the floor then: where he is, and how high the top of his head.)
	crowd?: (
		tl: CourtTimeline,
		t: number,
	) => readonly { pid: number; x: number; y: number; top: number }[];
	// How long his legs are (feet).
	leg: (tl: CourtTimeline, pid: number) => number;
	// (No baskets, on a field.)
	hoopX?: number;
	// Who of the other side is nearest to the man who has the ball in play, and who that
	// is (nobody: -1).
	onBall?: (tl: CourtTimeline, t: number) => { guard: number; man: number };
	// Whether he is there to stop the other side (a field's).
	guards?: (tr: Track) => boolean;
	// How far ahead of the picture men are begun (ms), all of them on at one moment
	// and more of them than ten, say: 1500, if nothing.
	lead?: number;
	// What a man has in his hands then: nothing (0), the ball on his dribble (1), in
	// both (2) - up to 5, as his network was taught it.
	hands?: (tl: CourtTimeline, tr: Track, t: number) => number;
	// Where a hand of his is to be, or both, by a moment (on the floor as he is, so
	// high over it): the next from `t0` on, before `t1`. (None: read off his acts,
	// see reachOf.)
	reach?: (
		tr: Track,
		t0: number,
		t1: number,
	) => (Omit<Reach, "at"> & { x: number; y: number; z: number }) | undefined;
	// Whether he goes round, or off another way, so quick then that he is told of
	// it closer together (see mover.ts Says).
	close?: (tr: Track, t: number) => boolean;
	// (Whether he is coming round to the hoop for a jump shot then, or up at it.)
	turns?: (tl: CourtTimeline, tr: Track, t: number) => boolean;
	// Hold of a man, or held, and down (see mover.ts Floor): that man where he is on
	// the floor.
	floor?: (tr: Track, t: number) => Floor | undefined;
	// WITH THE BALL: when, from `a` to `b`, it is worth telling him where it is - on
	// the floor (`floor`; taken behind his back there: `behind`), at its highest in his
	// hand, every so often held in both - and where it is at one of those but on the
	// floor.
	marks?: (
		tl: CourtTimeline,
		pid: number,
		a: number,
		b: number,
	) => { t: number; floor?: true; behind?: true }[];
	inHand?: (
		tl: CourtTimeline,
		pid: number,
		t: number,
	) => { x: number; y: number; z: number; hand: -1 | 0 | 1 };
	// From when to when an act has him off the floor.
	air?: (a: Act) => readonly [number, number] | undefined;
	// (On his dribble, the top of a bounce then: how it goes, and where his hand has it
	// is as real men's - see bounces.ts. None: as inHand has it.)
	bounce?: (tl: CourtTimeline, tr: Track, t: number) => Bounced | undefined;
	// Whether where he has it in both hands then is where a real man was tracked to
	// have it (see ballWay.ts), and not only how the game's own man holds it.
	tracked?: (tl: CourtTimeline, tr: Track, t: number) => boolean;
};

let net: Net | undefined;
export const setNet = (is: Net | undefined): void => {
	net = is;
	under = undefined;
	busy = new WeakMap();
};

// WHEN HE IS FREE: from one thing of the game's to the next. (Before the ball
// gets to him, his hands are up for it; and a moment after it is gone.)
const CATCH_BEFORE = 550;
const GONE_AFTER = 350;
// (Taught to go with the ball in his hands, he is free with it too, but for so
// long after he has caught it; and once it is gone, his arm still out after it,
// he is no longer busy with that than this.)
const CAUGHT = 150;
const LET_GO = 130;
type Span = readonly [number, number];
// All he is busy with over so much of the game at a time, in order: worked out
// once.
const PIECE_MS = 8000;
// When he is on the man with the ball (see onBallIn).
const CHECK_MS = 160;
// (Of so many of those checks round a moment, so many: he is on him.)
const ON_ROUND = 2;
const ON_MOST = 3;
// (And in front of him: between him and the basket at his end, or no further off
// that line than so - the cosine of it, 80 degrees. Behind him he is a man on the
// run after another.)
const FRONT = 0.17365;
const fronts = (
	game: Game,
	me: { x: number; y: number },
	man: { x: number; y: number },
): boolean => {
	const [x, y] = [me.x - man.x, me.y - man.y];
	const d = Math.hypot(x, y);
	if (game.hoopX === undefined) {
		return true;
	}
	const hx = MID.x + (me.x > MID.x ? 1 : -1) * game.hoopX - man.x;
	const hy = MID.y - man.y;
	return x * hx + y * hy >= FRONT * d * Math.hypot(hx, hy);
};
// WHO IS ON THE BALL: whoever of the other side is nearest to the man who has it and in
// front of him, as those on film were told from the rest his network was taught by - not
// whom he was given: it is as often the man who has switched onto him, or come to help,
// or picked him up on his way back. (He was told by whom he was given, and then 1 in 4
// of those before the ball were told they were men away from it, and stood up like
// them.)
const onBall = new WeakMap<CourtTimeline, Map<number, Map<number, Span[]>>>();
const onBallIn = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	piece: number,
): readonly Span[] => {
	let kept = onBall.get(tl);
	if (!kept) {
		kept = new Map();
		onBall.set(tl, kept);
	}
	let men = kept.get(piece);
	if (!men) {
		men = new Map<number, Span[]>();
		const t0 = piece * PIECE_MS;
		const was: number[] = [];
		for (
			let k = -ON_ROUND;
			k * CHECK_MS < PIECE_MS + ON_ROUND * CHECK_MS;
			k++
		) {
			const q = t0 + k * CHECK_MS;
			const on = game.onBall?.(tl, q);
			const me = on && tl.tracks.get(on.guard);
			const man = on && tl.tracks.get(on.man);
			was.push(
				me && man && fronts(game, game.spot(tl, me, q), game.spot(tl, man, q))
					? me.pid
					: -1,
			);
		}
		for (let k = ON_ROUND; k < was.length - ON_ROUND; k++) {
			const round = was.slice(k - ON_ROUND, k + ON_ROUND + 1);
			const pid = round.find(
				(p) => p >= 0 && round.filter((o) => o === p).length >= ON_MOST,
			);
			if (pid === undefined) {
				continue;
			}
			const q = t0 + (k - ON_ROUND) * CHECK_MS;
			const his = men.get(pid) ?? [];
			men.set(pid, his);
			const last = his.at(-1);
			if (last?.[1] === q) {
				his[his.length - 1] = [last[0], q + CHECK_MS];
			} else {
				his.push([q, q + CHECK_MS]);
			}
		}
		kept.set(piece, men);
	}
	return men.get(tr.pid) ?? [];
};
let busy = new WeakMap<Track, Map<number, Span[]>>();
// UP AT A SHOT (see rimWall.ts), his whole body goes: the run at the shooter,
// the last long step, up off the one foot, a hand out at the ball, down on the
// other and on by him. So it is no move of its own laid over his run, but the
// same man on the same run, told where a hand of his is to be, and when.
// (And one with a hand up at a man who has just caught it, on the way out to
// him: see closeHands.ts. And one up at a ball off the rim, not to come down with
// it: see upForIt.ts.) Taught to leave the floor - down into it, up off it, his weight
// on gravity alone till he is back on it and gives (Net leaps) - he goes up in the
// shooter's way at the rim himself, and at a ball he does not get.
// (Or one out at a ball that is another man's, or on its way to him: taught to have a hand
// anywhere, at a throw, a catch, on his dribble, he puts it there himself.)
const SWIPES = /^(reach|poke)/;
const swipes = (a: Act): boolean =>
	passesHimself() && a.look !== undefined && SWIPES.test(a.anim);
const reachesIn = (a: Act): boolean =>
	net?.reaches === true &&
	(a.aim !== undefined ||
		swipes(a) ||
		a.handTo !== undefined ||
		(!!a.look &&
			(!a.jump || net.leaps) &&
			(baseOf(a.anim) === "contest" ||
				(a.anim === "rebound" && !!a.jump && !a.quiet && !a.tap))));
// HOW MUCH HIS HANDS ARE UP THERE, `t` (0 to 1): on their way to it, at it, and down
// again, so long either side of it, ms. They are not for anything else meanwhile - a
// hand on the man he goes up at, an arm tucked in off him (see evaluate.ts feelNow,
// tuckAt).
const REACH_EASE = 200;
export const handsUp = (tr: Track, t: number): number => {
	let up = 0;
	for (const a of net ? tr.acts : []) {
		if (a.t0 - REACH_EASE > t) {
			break;
		}
		if (a.t1 + REACH_EASE > t && reachesIn(a)) {
			const off = Math.max(a.t0 - t, t - a.t1, 0);
			up = Math.max(up, 1 - off / REACH_EASE);
		}
	}
	return up;
};
// How real men have it there (30 of them at jumpers, off film; feet, theirs a
// typical man's body): his wrist so high for one who stays on his feet, and so
// much more the higher he goes; so far out ahead of his hips at the ball, from
// right by the shooter to well short of him, and across him.
const WRIST_UP = 7.7;
const WRIST_LEAP = 0.75;
const WRIST_NEAR = [0.6, 5] as const;
const WRIST_MOST = 8.5;
const WRIST_OUT = [1.2, 0.2, 1.0] as const;
const WRIST_OUT_MOST = 2.6;
const WRIST_ACROSS = [0.7, 0.9] as const;
// (He goes on at the ball the way he runs, not turned back at it as he passes:
// at this pace, ft/s, that counts half.)
const RUNS_ON = 14;
// (His hand at its highest this long after it goes, ms, and so much more.)
const WRIST_AFTER = [-20, 80] as const;
// (At a man who has caught it: this long after it starts up, and so much
// lower.)
const WRIST_IN = 380;
const WRIST_CATCH = 0.4;
// OFF THE FLOOR, his weight on gravity alone (137 leaps of NBA men with a hand up, put
// on a typical man's bones): his wrist is so high and what gravity has him up by then,
// lower only as he reaches out from over himself (his shoulder there, his arm as long
// as that); so far out ahead of his hips, and one of them alone so far to its own side.
// (At the rim, or for a ball he does not get to: there as the shot goes, if it does as
// he is up, no sooner than so long after he has left the floor or before he is back on
// it; not that, at the top of it.)
const AIR_SHOULDER = 5.45;
const AIR_ARM = 1.93;
const AIR_OVER = 0.5;
const AIR_OUT = [0, 0.9] as const;
const AIR_SIDE = [0.1, 1.2] as const;
const WRIST_AIR = 90;
const airWrist = (out: number): number => {
	const r = Math.min(1.6, Math.max(0, out - AIR_OVER));
	return AIR_SHOULDER + Math.sqrt(AIR_ARM * AIR_ARM - r * r);
};
type Told = Omit<Reach, "at"> & {
	x: number;
	y: number;
	z: number;
	// (How far out from over himself, one he gets.)
	out?: number;
};
// UP AT A BALL OFF THE RIM: his wrist under it, as far from his hips as real men
// have theirs there (the farthest, ft), as high as he gets on that jump - or, his
// hand on it, as high as it is.
const BALL_OUT = 2;
const UNDER_BALL = 0.45;
const BALL_UP = 7.7;
// (Told that much higher, his hand is on it: his arm as it is drawn is not as straight
// up, nor as long, as the one that was worked out for him - see blocks.ts. Off the floor
// by himself he goes up that much higher.)
const TIP_OVER = 0.35;
const offFloor = (a: Act, t: number): number => {
	const [up, down, peak] = a.jump!;
	const u = ((t - a.t0) / (a.t1 - a.t0) - up) / (down - up);
	return 4 * peak * Math.max(0, u * (1 - u));
};
// (Off the floor for the rim with it: up as high as he is staged to be - or, thrown
// down, as high as it takes his hand to be there by then, off the floor when he is
// staged to be, on gravity from there.)
const SLAM_MOST = 3.2;
// (So the ball leaves a shooter's hand as high as it leaves real ones': 8.7 ft at a two.)
const LEAP_SHOT = 1.12;
const finishLeap = (
	game: Game,
	a: Act,
	by: number,
	at: Place & { t: number },
): Leap | undefined => {
	const air = game.air?.(a);
	if (!air) {
		return undefined;
	}
	const [off, on] = air;
	// (Up for a lob, as high as it takes his hand too.)
	if (!a.rim && a.lobbed === undefined) {
		const high = a.jump![2] * by * (shoots(a) ? LEAP_SHOT : 1);
		return { t: (off + on) / 2, high: Math.min(LEAP_MOST, high) };
	}
	const s = Math.max(0.15, (at.t - off) / 1000);
	const up = at.z - airWrist(Math.hypot(at.dx, at.dy));
	const v = Math.min(
		Math.sqrt(64.4 * SLAM_MOST),
		Math.max(2, up / s + 16.1 * s),
	);
	return { t: off + (v / 32.2) * 1000, high: (v * v) / 64.4 };
};
// (Whether the top of his leap there can be from `t0` till `t1`, whatever his hands
// do: see finishLeap and leapOf.)
const RISES_MOST = (Math.sqrt(64.4 * SLAM_MOST) / 32.2) * 1000;
const leapsIn = (
	game: Game,
	{ act, kind, up }: Play,
	t0: number,
	t1: number,
): boolean => {
	if (!act) {
		return false;
	}
	if (kind === "finish" && up !== "tip") {
		const air = game.air?.(act);
		return !!air && air[0] < t1 && Math.max(air[1], air[0] + RISES_MOST) >= t0;
	}
	return act.t0 < t1 && act.t1 >= t0;
};
const topOf = (a: Act): number =>
	a.t0 + ((a.jump![0] + a.jump![1]) / 2) * (a.t1 - a.t0);
const upBy = ({ t: top, high }: Leap, t: number): number =>
	high * Math.max(0, 1 - ((t - top) / halfUp(high)) ** 2);
// THE LEAP ITSELF, in feet of a typical man's: up for a ball, as high as it takes his
// hand to be on it then. At a shot he is staged higher than real men go (see
// film/leaps.ts): off the floor when he is staged to be, up as high as they are, and
// back down so much the sooner. (Hardly off his toes, none.)
const LEAP_NONE = 0.12;
const LEAP_MOST = 3;
// (So his feet are as far off the floor at the rim as theirs: .6 ft for the middle one.)
const LEAP_FEET = 1.15;
const leapOf = (
	a: Act,
	by: number,
	at?: { t: number; gets?: number; out?: number },
): Leap | undefined => {
	if (!net?.leaps || !a.jump) {
		return undefined;
	}
	const top = topOf(a);
	const [off, on] = [a.jump[0], a.jump[1]].map((u) => a.t0 + u * (a.t1 - a.t0));
	// (Up at a ball he only gets a hand to, and has it in his hands once he is down
	// again: as high as he is staged to be, not as high as would have him still up
	// there for it.)
	if (at?.gets !== undefined && !a.tap && (at.t <= off! || at.t >= on!)) {
		return { t: top, high: Math.min(LEAP_MOST, a.jump[2] * by) };
	}
	if (at?.gets !== undefined && !a.tap) {
		const s = (at.t - top) / 1000;
		const high = at.gets - airWrist(at.out ?? 0) + 16.1 * s * s;
		return high > LEAP_NONE
			? { t: top, high: Math.min(LEAP_MOST, high) }
			: undefined;
	}
	// (Out on the floor, and after a ball off the rim, they are staged as high as
	// real men go: see rimWall.ts, upForIt.ts.)
	const real = a.tap || a.handTo || a.aim !== undefined;
	const high =
		(real ? a.jump[2] : realHigh(a) * LEAP_FEET) * by + (a.tap ? TIP_OVER : 0);
	if (high <= LEAP_NONE) {
		return undefined;
	}
	return {
		t: real ? top : Math.min(top, off! + halfUp(high)),
		high: Math.min(LEAP_MOST, high),
	};
};
// (A shot that goes as he is up at it.)
const shotIn = (tl: CourtTimeline, tr: Track, a: Act): number | undefined => {
	for (const s of tl.ball) {
		if (s.t0 > a.t1) {
			break;
		}
		if (
			s.kind === "fly" &&
			s.t0 > a.t0 &&
			"pid" in s.from &&
			tl.tracks.get(s.from.pid)?.team !== tr.team
		) {
			return s.t0;
		}
	}
	return undefined;
};
const ballReach = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	a: Act,
	{ at, t }: NonNullable<Act["handTo"]>,
	by: number,
): Told => {
	const me = game.spot(tl, tr, t);
	const dx = at.x - me.x;
	const dy = at.y - me.y;
	const k = Math.min(
		1,
		BALL_OUT / Math.max(1e-3, Math.sqrt(dx * dx + dy * dy)),
	);
	const top = (at.z - UNDER_BALL) * by;
	const leap = a.reach ? undefined : leapOf(a, by);
	const own =
		(leap
			? airWrist(0) + upBy(leap, t)
			: BALL_UP + WRIST_LEAP * (a.jump?.[2] ?? 0)) +
		0.6 * (hash01(tr.pid * 13 + 5, Math.round(t / 11)) - 0.5);
	const k1 = leap ? Math.min(k, (AIR_OUT[0] + AIR_OUT[1]) / BALL_OUT) : k;
	// (Up to block it - see blocks.ts - he is off the floor as far as that takes a man
	// of his build: his own arm is put to the ball from there.)
	const feet =
		a.tap && a.jump
			? offFloor(a, t) * by + (net?.leaps ? TIP_OVER : 0)
			: undefined;
	const out = Math.sqrt(dx * dx + dy * dy) * k1 * by;
	const gets =
		feet === undefined ? top : (net?.leaps ? airWrist(out) : BALL_UP) + feet;
	return {
		t,
		left: a.oneHand === "L",
		x: me.x + dx * k1,
		y: me.y + dy * k1,
		z: a.reach ? gets + (net?.leaps ? 0 : TIP_OVER) : own,
		...(a.reach ? { gets, out } : {}),
	};
};
// (As far out as real men's arm is from their hips, the ball no lower than they bend for.
// In nobody's hands, it is about as high as a man's chest.)
const SWIPE_AT = 0.45;
const SWIPE_OUT = 2.6;
const SWIPE_HIGH = [2.6, 4, 6.5] as const;
const swipeAt = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	a: Act,
	by: number,
): Told => {
	const t = a.t0 + SWIPE_AT * (a.t1 - a.t0);
	const me = game.spot(tl, tr, t);
	const at = game.ball(tl, t) ?? a.look!;
	const far = Math.hypot(at.x - me.x, at.y - me.y);
	const k = Math.min(1, SWIPE_OUT / by / Math.max(1e-3, far));
	const s = tl.ball[tl.ball.findLastIndex((b) => b.t0 <= t)];
	const [low, mid, high] = SWIPE_HIGH;
	const z = s?.kind === "hold" ? game.inHand!(tl, s.pid, t).z * by : mid;
	return {
		t,
		left: a.mirror === true,
		x: me.x + (at.x - me.x) * k,
		y: me.y + (at.y - me.y) * k,
		z: Math.max(low, Math.min(high, z)),
	};
};
const reachOf = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	a: Act,
	by: number,
): Told | undefined => {
	if (a.handTo) {
		return ballReach(game, tl, tr, a, a.handTo, by);
	}
	if (swipes(a)) {
		return swipeAt(game, tl, tr, a, by);
	}
	const leap = leapOf(a, by);
	// (Off the floor at it, nobody said when it goes.)
	const up = a.aim === undefined && !!a.jump;
	const goes = up ? shotIn(tl, tr, a) : a.aim;
	const ball = (goes !== undefined && game.ball(tl, goes)) || a.look;
	if (!ball) {
		return undefined;
	}
	const after =
		goes === undefined
			? 0
			: WRIST_AFTER[0] + WRIST_AFTER[1] * hash01(tr.pid, Math.round(goes / 7));
	let t: number;
	if (up) {
		const top = leap?.t ?? topOf(a);
		const air = Math.max(0, (leap ? halfUp(leap.high) : 0) - WRIST_AIR);
		t = Math.max(top - air, Math.min(top + air, (goes ?? top) + after));
	} else {
		t =
			goes === undefined
				? Math.min(a.t0 + WRIST_IN, (a.t0 + a.t1) / 2)
				: goes + after;
	}
	const me = game.spot(tl, tr, t);
	const [b, c] = [game.spot(tl, tr, t - 60), game.spot(tl, tr, t + 60)];
	let dx = ball.x - me.x;
	let dy = ball.y - me.y;
	const far = Math.sqrt(dx * dx + dy * dy);
	const n = Math.max(far, 0.5);
	dx = dx / n + (c.x - b.x) / 0.12 / (2 * RUNS_ON);
	dy = dy / n + (c.y - b.y) / 0.12 / (2 * RUNS_ON);
	const m = Math.max(1e-3, Math.sqrt(dx * dx + dy * dy));
	const his = (k: number) =>
		hash01(tr.pid * 13 + k, Math.round((a.aim ?? a.t0) / 11));
	const out = Math.min(
		WRIST_OUT_MOST,
		WRIST_OUT[0] + WRIST_OUT[1] * far + WRIST_OUT[2] * (his(1) - 0.2),
	);
	const left = a.mirror === true;
	if (leap || up) {
		// (Straight up with both, in his way; or a ball he does not get to, with both or
		// one of them.)
		const both =
			a.anim === "contestTwo" || (a.anim === "rebound" && his(4) < 0.5);
		const ahead = Math.min(far, AIR_OUT[0] + AIR_OUT[1] * his(1));
		const side = both
			? 0
			: (AIR_SIDE[0] + AIR_SIDE[1] * his(2)) * (left ? 1 : -1);
		return {
			t,
			left,
			...(both ? { both } : {}),
			x: me.x + (dx * ahead + dy * side) / m,
			y: me.y + (dy * ahead - dx * side) / m,
			z:
				airWrist(Math.sqrt(ahead * ahead + side * side)) +
				(leap ? upBy(leap, t) : 0) +
				0.4 * (his(3) - 0.5),
		};
	}
	// (Across him: a right hand to his left. On the floor y goes down, so his
	// left is (dy, -dx).)
	const across = (WRIST_ACROSS[0] - WRIST_ACROSS[1] * his(2)) * (left ? -1 : 1);
	return {
		t,
		left,
		x: me.x + (dx * out + dy * across) / m,
		y: me.y + (dy * out - dx * across) / m,
		z: Math.min(
			WRIST_MOST,
			WRIST_UP +
				WRIST_LEAP * (a.jump?.[2] ?? 0) +
				WRIST_NEAR[0] * Math.max(0, 1 - far / WRIST_NEAR[1]) +
				0.3 * (his(3) - 0.5) -
				(goes === undefined ? WRIST_CATCH : 0),
		),
	};
};
const reaches = new WeakMap<Act, ReturnType<typeof reachOf>>();
const likes = new WeakMap<Act, Like>();
const handles = (game: Game): boolean =>
	net?.handles === true && game.inHand !== undefined;
const isHis = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid;
// (A pass of his: over with as the ball is gone, and his hand has gone on after
// it as far as LET_GO. What his arms do from there is his own.)
const passGone = (tl: CourtTimeline, pid: number, a: Act): number => {
	for (const s of tl.ball) {
		if (s.t0 > a.t1) {
			break;
		}
		if (
			s.kind === "fly" &&
			s.t0 >= a.t0 &&
			"pid" in s.from &&
			s.from.pid === pid
		) {
			return Math.min(a.t1, s.t0 + LET_GO);
		}
	}
	return a.t1;
};
// THE BALL INTO HIS HANDS AND OUT OF THEM. Taught that, he catches a pass, holds it
// and throws it himself: told where film has it in real men's hands then (see
// plays.ts), and when - not taken out of himself for it.
export const passesHimself = (): boolean => net?.passes === true && net.handles;
const playsIn = (game: Game, tl: CourtTimeline): Plays | undefined =>
	passesHimself() && handles(game)
		? playsOf(tl, net!.finishes && net!.leaps)
		: undefined;
// UP FOR A JUMP SHOT (see plays.ts): how much of his arms are his shot's just then, 0 to
// 1 - over the first of it as he takes the ball up, and off it again once he is down.
const SHOT_TAKES = 260;
const SHOT_LEAVES = [60, 320] as const;
// (No shot of his is further than this from when it is let go.)
const SHOT_NEAR = 2000;
const eased = (x: number): number => {
	const u = Math.max(0, Math.min(1, x));
	return u * u * (3 - 2 * u);
};
export const shootsAt = (
	game: Game,
	tl: CourtTimeline,
	pid: number,
	t: number,
): number => {
	const all = playsIn(game, tl)?.get(pid);
	for (const p of all ?? []) {
		if (
			p.kind !== "finish" ||
			Math.abs(p.t - t) > SHOT_NEAR ||
			!(shoots(p.act!) || laysIn(p.act!))
		) {
			continue;
		}
		const { t0 } = p.act!;
		// (Off the floor, till he is down; at the line, till it is gone, his hands left up
		// there after it: see moves/follow.ts.)
		const down = game.air!(p.act!)?.[1] ?? p.act!.t1;
		const [from, to] = SHOT_LEAVES;
		if (t > t0 && t < down + to) {
			return Math.min(
				eased((t - t0) / SHOT_TAKES),
				1 - eased((t - down - from) / (to - from)),
			);
		}
	}
	return 0;
};
const places = new WeakMap<Play, Place>();
// (No farther from where the game's own man has it, as he is him again just after the
// catch or was just before the throw - or puts it down on his dribble, or took it up
// off it - than hands go in that time: feet a second.)
const HANDS_GO = { catch: 8, throw: 12 };
// A BALL OFF THE RIM, OR LOOSE: both his hands where it is as he gets to it, there is
// no other place for it. (Told a little over where it is, they are at it: his wrists a
// hand's breadth over the middle of it, more with his arms all the way up - from so
// high, over so many feet.)
const BOTH_OVER = 0.7;
// (Told so much lower in the air, he is off the floor as high as the game has him.)
const BOTH_UNDER = 0.15;
const boardAt = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	{ t, act }: Play,
): Place => {
	const by = LEG / game.leg(tl, tr.pid);
	const at = game.inHand!(tl, tr.pid, t + 1);
	const { x, y } = game.spot(tl, tr, t);
	const z = at.z * by;
	const [dx, dy] = [(at.x - x) * by, (y - at.y) * by];
	// (Only off his feet for it as the game has him go up, and as high: it is his arms
	// that are at it, all the way up.)
	const out = Math.min(AIR_OUT[1], Math.sqrt(dx * dx + dy * dy));
	const gets = act?.jump
		? offFloor(act, t) * by + airWrist(out) - BOTH_UNDER
		: undefined;
	return {
		x,
		y,
		dx,
		dy,
		z: (net?.leaps ? gets : undefined) ?? z + BOTH_OVER,
		left: false,
		both: true,
		...(gets === undefined ? {} : { gets, out }),
	};
};
// AT THE RIM: his wrist where the game has it as the ball goes from it (or both of them,
// if both are on it then), for he has to be right there. Laid in, he is up as high as he
// is staged to be, and it is his arm that gets it there; thrown down, he gets up to it.
const ON_IT = 1.1;
// (How high real men's hips are as they leave the floor for it, up on their toes.)
const HIPS_OFF = 3.37;
// (Laid in, his arm is as straight as real men's by then: his wrist so far from its
// shoulder, 150 degrees of elbow.)
const LAID_ARM = 1.867;
// (`at`: when his hands are looked at, a moment before he lets it go, or - a lob - as
// he has it.)
const finishAt = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	{ t, act, kind, up }: Play,
): Place => {
	const { x, y } = game.spot(tl, tr, t);
	const seen = kind === "board" ? t + 1 : t - 1;
	const him = game.him(tl, tr.pid, seen);
	if (!him) {
		return { x, y, dx: 0, dy: 0, z: BALL_UP, left: false, both: true };
	}
	const by = LEG / him.leg;
	const ball = game.inHand!(tl, tr.pid, seen);
	const off = ({ end }: Limb) => {
		const w = him.on(end);
		return Math.hypot(w.x - ball.x, w.y - ball.y, w.z - ball.z);
	};
	const [r, l] = [off(him.sk.armR), off(him.sk.armL)];
	// (Shooting it, he goes up off both feet with it in both his hands, whichever of them it
	// is that sends it.)
	const both = shoots(act!) || (r < ON_IT && l < ON_IT && up !== "tip");
	const left = l < r;
	// (On the body he is known on, his arms as far up as they are on his own: that one's
	// are longer, and so is its trunk.)
	asKnown(him, by);
	if (up === "tip") {
		// (His hand at it, where it rides in it: as much higher as that one's is than his
		// own.)
		const { z: his } = him.on((left ? him.sk.armL : him.sk.armR).end);
		const z = FRAME[left ? 14 : 17]! + (ball.z - his) * by;
		const [dx, dy] = [(ball.x - x) * by, (y - ball.y) * by];
		const k = Math.min(1, AIR_OUT[1] / Math.max(1e-3, Math.hypot(dx, dy)));
		return { x, y, dx: dx * k, dy: dy * k, z, left, both: false, gets: z };
	}
	const high = !!act!.rim || up === "lob";
	if (!high) {
		for (const s of [0, 3]) {
			const v = [0, 1, 2].map((c) => FRAME[12 + s + c]! - FRAME[s + c]!);
			const k = LAID_ARM / Math.max(1e-3, Math.hypot(...v));
			for (let c = 0; k > 1 && c < 3; c++) {
				FRAME[12 + s + c] = FRAME[s + c]! + v[c]! * k;
			}
		}
	}
	const at = (c: number) =>
		both ? (FRAME[12 + c]! + FRAME[15 + c]!) / 2 : FRAME[(left ? 12 : 15) + c]!;
	const on = {
		x,
		y,
		dx: at(0) - (x - MID.x) * by,
		dy: at(1) - (MID.y - y) * by,
		left: left && !both,
		both,
	};
	if (high) {
		return { ...on, z: at(2), gets: at(2) };
	}
	// (Laid in, as far up over his hips as there: they are as high as his own legs
	// have got them by then.)
	const leap = finishLeap(game, act!, by, { ...on, z: 0, t });
	const hips = (FRAME[20]! + FRAME[23]!) / 2;
	return {
		...on,
		z: at(2) + (leap ? HIPS_OFF + upBy(leap, t) - hips : 0),
		laid: true,
	};
};
// HOW THE REAL MAN HAD HIMSELF. The game goes by one man's finish off film (see
// moves/finish.ts): which knee he drove up, how far over he leaned and to which side, where
// he took the ball round whom. Told only whose hand and where it is at the end of it, every
// one of them came out the same man's. So he is told all of that one's body, moment by
// moment, from as he goes into it till he is down - and has it his own way, on his own legs.
const DOES_EACH = 50;
const DOES_IN = 260;
const DOES_OUT = [40, 300] as const;
// (His arms go with no steps of his then.)
const DOES_TOLD = ARMS_TOLD + LOW_TOLD;
// (Worked out a few moments at a time, ahead of when he is told of them: see bit.)
const DOES_BIT = 4;
type Does = {
	t0: number;
	down: number;
	n: number;
	// (So many of them are worked out.)
	made: number;
	is: Float32Array;
};
const doing = new WeakMap<readonly Play[], Does[]>();
const NO_DOES: Does[] = [];
const doesIn = (game: Game, tl: CourtTimeline, tr: Track): Does[] => {
	const plays = playsIn(game, tl)?.get(tr.pid);
	if (!plays) {
		return NO_DOES;
	}
	let all = doing.get(plays);
	if (!all) {
		all = plays.flatMap(({ kind, act: a }) => {
			if (kind !== "finish" || !(laysIn(a!) || a!.rim)) {
				return [];
			}
			const down = game.air!(a!)?.[1] ?? a!.t1;
			const n = Math.ceil((down + DOES_OUT[1] - a!.t0) / DOES_EACH) + 1;
			const is = new Float32Array(n * DOES_TOLD);
			return [{ t0: a!.t0, down, n, made: 0, is }];
		});
		doing.set(plays, all);
	}
	return all;
};
const LOWS_OF = new Float64Array(LOW_TOLD);
const ONE_OF = new Float64Array(DOES_TOLD);
const doesMore = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	d: Does,
	to: number,
): void => {
	for (; d.made < Math.min(d.n, to); d.made++) {
		const at = d.made * DOES_TOLD;
		const him = game.him(tl, tr.pid, d.t0 + d.made * DOES_EACH);
		if (him) {
			asKnown(him, LEG / him.leg);
			waysOf(FRAME, 0, ONE_OF);
			lowOf(FRAME, 0, LOWS_OF, Math.min(FRAME[32]!, FRAME[35]!) - ANKLE);
			ONE_OF.set(LOWS_OF, ARMS_TOLD);
			d.is.set(ONE_OF, at);
		} else if (at > 0) {
			d.is.copyWithin(at, at - DOES_TOLD, at);
		}
	}
};
// (Those he is told of by `till`, not worked out yet: the finish, and how many of them.)
const doesTill = (
	game: Game,
	c: Chain,
	till: number,
): { d: Does; to: number } | undefined => {
	if (!c.says.does) {
		return undefined;
	}
	for (const d of doesIn(game, c.tl, c.tr)) {
		const to = Math.min(d.n, Math.ceil((till - d.t0) / DOES_EACH) + 1);
		if (d.made < to && d.down + DOES_OUT[1] > c.st.t0) {
			return { d, to };
		}
	}
	return undefined;
};
const DONE_IT = { w: 0, is: new Float64Array(DOES_TOLD) };
const doesAt = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { w: number; is: Float64Array } | undefined => {
	for (const d of doesIn(game, tl, tr)) {
		if (t < d.t0 || t > d.down + DOES_OUT[1]) {
			continue;
		}
		const f = (t - d.t0) / DOES_EACH;
		const i = Math.min(Math.floor(f), d.n - 2);
		doesMore(game, tl, tr, d, i + 2);
		for (let k = 0; k < DOES_TOLD; k++) {
			const x = d.is[i * DOES_TOLD + k]!;
			DONE_IT.is[k] = x + (d.is[(i + 1) * DOES_TOLD + k]! - x) * (f - i);
		}
		DONE_IT.w = Math.min(
			eased((t - d.t0) / DOES_IN),
			1 - eased((t - d.down - DOES_OUT[0]) / (DOES_OUT[1] - DOES_OUT[0])),
		);
		return DONE_IT;
	}
	return undefined;
};
const playAs = (game: Game, tl: CourtTimeline, tr: Track, p: Play): Place => {
	let is = places.get(p);
	if (is) {
		return is;
	}
	if (p.kind === "finish" || p.up) {
		is = finishAt(game, tl, tr, p);
		places.set(p, is);
		return is;
	}
	if (p.kind === "board") {
		is = boardAt(game, tl, tr, p);
		places.set(p, is);
		return is;
	}
	if (p.kind === "fake" || p.kind === "set") {
		is = (p.kind === "set" ? setAt : fakedAt)(game, tl, tr, p);
		places.set(p, is);
		return is;
	}
	const two = passAs(game, tl, tr, p);
	for (const [q, at] of two) {
		places.set(q, at);
	}
	return places.get(p)!;
};
// (How far off where the game's own man has it, as he is him again just before or after,
// a place can be.)
type Within = { dx: number; dy: number; z: number; reach: number };
const withinOf = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	p: Play,
	free: Span | undefined,
): Within | undefined => {
	const own =
		free &&
		(p.kind === "catch"
			? Math.min(free[1], (p.bounced ?? Infinity) - 1)
			: Math.max(free[0], p.bounced ?? -Infinity));
	const reach =
		own === undefined
			? 0
			: (HANDS_GO[p.kind as "catch" | "throw"] * Math.abs(own - p.t)) / 1000;
	// (Farther than anybody's hands are from anywhere of his, there is nothing to it.)
	if (own === undefined || reach >= 5 || game.hands!(tl, tr, own) !== 2) {
		return undefined;
	}
	const by = LEG / game.leg(tl, tr.pid);
	const at = game.inHand!(tl, tr.pid, own);
	const him = game.spot(tl, tr, own);
	return {
		dx: (at.x - him.x) * by,
		dy: (him.y - at.y) * by,
		z: at.z * by,
		reach,
	};
};
const keptWithin = (is: Place, w: Within | undefined): Place => {
	if (!w) {
		return is;
	}
	const { dx, dy, z } = w;
	const far = Math.hypot(is.dx - dx, is.dy - dy, is.z - z);
	const k = far > w.reach ? w.reach / far : 1;
	return {
		...is,
		dx: dx + (is.dx - dx) * k,
		dy: dy + (is.dy - dy) * k,
		z: z + (is.z - z) * k,
	};
};
// A PASS, FROM THE ONE TO THE OTHER: where the ball is as it goes and as it gets there, of
// each of the two who does that by himself. Where real men most like him had it - and with
// somebody in the way of it from there to there, where the next like him did, clear of
// him (see clearWay.ts).
// (Told of it so high, his hands have it this much lower, feet: as drawn, 60 passes.)
const HAS_LOWER = 0.5;
const WAY_LOOK = 1.1;
const WAY_NEAR = 5;
const passAs = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	p: Play,
): [Play, Place][] => {
	const throws = p.kind === "throw";
	const mate = tl.tracks.get(p.other);
	const q =
		mate &&
		playsIn(game, tl)
			?.get(mate.pid)
			?.find(
				(o) =>
					o.kind === (throws ? "catch" : "throw") &&
					o.other === tr.pid &&
					Math.abs(o.t - p.there) < 1,
			);
	const ends = (
		[[tr, p], ...(mate && q ? [[mate, q]] : [])] as [Track, Play][]
	).map(([who, of]) => {
		const free = freeAt(game, tl, who, of.t);
		const within = withinOf(game, tl, who, of, free);
		return {
			who,
			of,
			free,
			within,
			is: keptWithin(placeOf(game, tl, who, of), within),
		};
	});
	const all = ends.map(({ of, is }): [Play, Place] => [of, is]);
	// (Handed over, or to nobody, or nobody by himself: as it is.)
	const [me, him] = ends;
	if (
		!game.crowd ||
		!mate ||
		!(me!.free || him?.free) ||
		(throws ? !p.act : q && !q.act)
	) {
		return all;
	}
	const [t0, t1] = throws ? [p.t, p.there] : [p.there, p.t];
	const on = ({ x, y, dx, dy, z }: Place, pid: number) => {
		const by = LEG / game.leg(tl, pid);
		return { x: x + dx / by, y: y - dy / by, z: z / by - HAS_LOWER };
	};
	const inHis = (pid: number, catches: boolean) =>
		game.inHand!(tl, pid, catches ? t1 + 1 : t0 - 1);
	const at = me!.free ? on(me!.is, tr.pid) : inHis(tr.pid, !throws);
	const his = him?.free ? on(him.is, mate.pid) : inHis(mate.pid, throws);
	const [a, b] = throws ? [at, his] : [his, at];
	const way = inWayOf(game, tl, [tr.pid, mate.pid], t0, t1, a, b);
	if (!way || nearestBy(a, b, way) >= CLEAR) {
		return all;
	}
	const endOf = (e: (typeof ends)[number] | undefined, as: typeof at) =>
		e?.free
			? placesOf(game, tl, e.who, e.of).map(({ place, unlike }) => {
					const is = keptWithin(place, e.within);
					return { is, at: on(is, e.who.pid), unlike };
				})
			: [{ is: undefined, at: as, unlike: 0 }];
	const [mine, its] = [endOf(me, at), endOf(him, his)];
	const two = clearOf<Place | undefined>(
		throws ? mine : its,
		throws ? its : mine,
		way,
	);
	const [my, other] = throws ? two : [two[1], two[0]];
	return ends.map(({ of, is }, i): [Play, Place] => [
		of,
		(i === 0 ? my : other) ?? is,
	]);
};
// (Whoever is near its way, as it goes by.)
const inWayOf = (
	game: Game,
	tl: CourtTimeline,
	but: readonly number[],
	t0: number,
	t1: number,
	a: { x: number; y: number },
	b: { x: number; y: number },
): InWay | undefined => {
	if (!(t1 > t0)) {
		return undefined;
	}
	const long = Math.hypot(b.x - a.x, b.y - a.y);
	const looks = Math.max(6, Math.ceil(long / WAY_LOOK));
	const men: (InWay["men"][number] & { by: boolean })[] = [];
	const his = new Map<number, (typeof men)[number]>();
	for (let k = 0; k < looks; k++) {
		const u = (k + 0.5) / looks;
		const x = a.x + (b.x - a.x) * u;
		const y = a.y + (b.y - a.y) * u;
		for (const m of game.crowd!(tl, t0 + (t1 - t0) * u)) {
			if (but.includes(m.pid)) {
				continue;
			}
			let one = his.get(m.pid);
			if (!one) {
				one = {
					xs: new Float32Array(looks).fill(Number.NaN),
					ys: new Float32Array(looks).fill(Number.NaN),
					top: m.top,
					by: false,
				};
				his.set(m.pid, one);
				men.push(one);
			}
			one.xs[k] = m.x;
			one.ys[k] = m.y;
			one.by ||= Math.hypot(m.x - x, m.y - y) < WAY_NEAR;
		}
	}
	const near = men.filter((m) => m.by);
	if (near.length === 0) {
		return undefined;
	}
	const s = tl.ball.find((o) => o.kind === "fly" && o.t0 === t0);
	const low =
		s?.kind === "fly" && !("pid" in s.to) && s.t1 < t1
			? { at: (s.t1 - t0) / 1000, x: s.to.x, y: s.to.y }
			: undefined;
	return { air: (t1 - t0) / 1000, looks, men: near, ...(low ? { low } : {}) };
};
// Which hand of his alone the ball goes out of, or just went out of, and how much it
// is that one's by then (0 to 1).
const ONE_FROM = 260;
// (Up to the rim with it he has it in that one as soon as his other is off it, not only
// as he lets go.)
const RIM_ONE = [380, 260] as const;
export const oneOf = (
	game: Game,
	tl: CourtTimeline,
	pid: number,
	t: number,
): { hand: "L" | "R"; w: number } | undefined => {
	const tr = tl.tracks.get(pid);
	const all = tr && playsIn(game, tl)?.get(pid);
	if (!all) {
		return undefined;
	}
	for (const p of all) {
		if (
			(p.kind === "throw" || p.kind === "finish") &&
			p.t > t - ONE_FROM &&
			p.t < t + (p.kind === "finish" ? RIM_ONE[0] + RIM_ONE[1] : ONE_FROM)
		) {
			const is = playAs(game, tl, tr, p);
			if (oneHanded(is)) {
				const u = Math.max(
					0,
					Math.min(
						1,
						p.kind === "finish"
							? 1 - (p.t - t - RIM_ONE[0]) / RIM_ONE[1]
							: 1 - (p.t - t) / ONE_FROM,
					),
				);
				return { hand: is.left ? "L" : "R", w: u * u * (3 - 2 * u) };
			}
		}
	}
	return undefined;
};
// A PASS GONE, his hands go on through it: which of them (none: both) and how much
// they still are (0 to 1). There as quick as a wrist turns over, held as long as real
// men's arms stay out after one, then let go.
const SENT_BY = 110;
const SENT_TILL = 380;
const SENT_OFF = 260;
export const sentOf = (
	game: Game,
	tl: CourtTimeline,
	pid: number,
	t: number,
): { hand?: "L" | "R"; w: number } | undefined => {
	const tr = tl.tracks.get(pid);
	const all = tr && playsIn(game, tl)?.get(pid);
	if (!all) {
		return undefined;
	}
	for (const p of all) {
		const since = t - p.t;
		if (p.kind === "throw" && since > 0 && since < SENT_TILL + SENT_OFF) {
			const is = playAs(game, tl, tr, p);
			const u = Math.min(
				1,
				since / SENT_BY,
				(SENT_TILL - since) / SENT_OFF + 1,
			);
			return {
				...(oneHanded(is) ? { hand: is.left ? "L" : "R" } : {}),
				w: u * u * (3 - 2 * u),
			};
		}
	}
	return undefined;
};
const HANGS_FROM = 40;
const busyIn = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	piece: number,
): Span[] => {
	let kept = busy.get(tr);
	if (!kept) {
		kept = new Map();
		busy.set(tr, kept);
	}
	let out = kept.get(piece);
	if (out) {
		return out;
	}
	out = [];
	const [t0, t1] = [piece * PIECE_MS, (piece + 1) * PIECE_MS];
	const put = (a: number, b: number) => {
		if (b > t0 && a < t1) {
			out!.push([a, b]);
		}
	};
	const withBall = handles(game);
	const plays = playsIn(game, tl)?.get(tr.pid);
	const caught = catchesOf(plays);
	for (const { kind, act, t } of plays ?? []) {
		// (Hung on the rim, he is the game's own man from there till he is down.)
		if (kind === "finish" && act!.rim && act!.rim.grip.length > 0) {
			put(t + HANGS_FROM, act!.t1);
		}
	}
	// (In both his hands then, and he only stands there with it.)
	const holds = (a: Act) =>
		plays !== undefined &&
		onlyHolds(a) &&
		isHis(tl.ball[tl.ball.findLastIndex((b) => b.t0 <= a.t0 + 1)], tr.pid);
	// (At the line he is himself, dead ball or not: see plays.ts.)
	const line = plays && net!.finishes ? linesOf(tl, tr) : [];
	const putOff = (a: number, b: number) => {
		let from = a;
		for (const l of line) {
			if (l.from < b && l.till > from) {
				put(from, l.from);
				from = l.till;
			}
		}
		if (from < b) {
			put(from, b);
		}
	};
	for (const a of tr.acts) {
		if (
			!a.flash &&
			!a.quiet &&
			!line.some((l) => l.after === a) &&
			!reachesIn(a) &&
			!(net?.meets && isUpAgainst(a)) &&
			!plays?.some((p) => p.act === a) &&
			!holds(a)
		) {
			put(
				a.t0,
				withBall && a.t1 > t0 && a.t0 < t1 && a.anim.startsWith("pass")
					? passGone(tl, tr.pid, a)
					: a.t1,
			);
		}
	}
	for (const [a, b] of game.off(tl)) {
		putOff(a, b);
	}
	put(-Infinity, tr.shown[0]?.[0] ?? Infinity);
	for (const [k, [a, on]] of tr.shown.entries()) {
		if (!on) {
			put(a, tr.shown[k + 1]?.[0] ?? Infinity);
		}
	}
	put(tl.end, Infinity);
	for (const s of tr.backs ?? []) {
		put(s.t0, s.t1);
	}
	for (const [k, s] of tl.ball.entries()) {
		const end = tl.ball[k + 1]?.t0 ?? tl.end;
		if (end + GONE_AFTER < t0 || s.t0 - CATCH_BEFORE > t1) {
			continue;
		}
		if (withBall && s.kind === "hold" && s.pid === tr.pid) {
			if (s.dead) {
				putOff(s.t0, end);
			}
			if (!isHis(tl.ball[k - 1], tr.pid) && !caught.has(s.t0)) {
				put(s.t0 - CATCH_BEFORE, s.t0 + CAUGHT);
			}
		} else if (
			(s.kind === "hold" && s.pid === tr.pid) ||
			(s.kind === "fly" && s.by === tr.pid)
		) {
			put(s.t0 - CATCH_BEFORE, end + GONE_AFTER);
		}
	}
	// (On the man with the ball: a thing of its own, if the network was taught it.)
	if (!net?.guards) {
		for (const [a, b] of onBallIn(game, tl, tr, piece)) {
			put(a, b);
		}
	}
	kept.set(piece, out);
	return out;
};
// FROM CUT TO CUT. Just after one he may be anywhere (see the timeline's cuts: a
// highlight begins on one), so nothing of a stretch is from the other side of it: told
// he was at the far end of the floor a moment ago, he flew on off the court. (At the
// very moment of it he is still where he was.)
const PAST_CUT = 1;
const shotOf = (tl: CourtTimeline, t: number): Span => [
	clipFrom(tl.cuts, t) + PAST_CUT,
	clipTill(tl.cuts, t),
];
// From when to when, round `t`, or not at all: no further than a few seconds.
// (Nor over a cut: see shotOf.)
const freeAt = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	t: number,
): Span | undefined => {
	const p = Math.floor(t / PIECE_MS);
	const shot = shotOf(tl, t);
	let from = Math.max((p - 1) * PIECE_MS, shot[0]);
	let till = Math.min((p + 2) * PIECE_MS, shot[1]);
	for (let k = p - 1; k <= p + 1; k++) {
		for (const [a, b] of busyIn(game, tl, tr, k)) {
			if (b <= t) {
				from = Math.max(from, b);
			} else if (a > t) {
				till = Math.min(till, a);
			} else {
				return undefined;
			}
		}
	}
	return [from, till];
};

// HIS STRETCHES: made and being made.
type Mark = {
	t: number;
	x: number;
	y: number;
	z: number;
	hand: -1 | 0 | 1;
	floor?: true;
	behind?: true;
};
type Chain = {
	tl: CourtTimeline;
	tr: Track;
	st: Stretch;
	seed: number;
	// How far on it is: which of its ends have the game's own frames in them (none,
	// the first, both), how many of the next one's are, then steps of a window.
	put: 0 | 1 | 2;
	nth: number;
	// (Which of the game's own frames he is told: see toldAt.)
	told: readonly number[];
	k: number;
	// (Which of BEFORE he is begun by.)
	sooner: 0 | 1;
	// (His own feet to the network's, and the court's middle: see says.)
	by: number;
	says: Says;
	// Where the ball is, at the moments he is told of it (see Game marks): the
	// first `at` of them worked out.
	marks: Mark[];
	marked: number;
	// The furthest on he has been looked at in it, the steps worked out ahead of the
	// picture too, and where the picture was last; and, let go of, from when on and
	// how long he takes to be the game's own man again (see letGo).
	seen: number;
	shown: number;
	left: number;
	over: number;
	// Whose arms he has, and whether there is no more of him than `st` has room for
	// (see goesOn).
	arms: Arms;
	ends: boolean;
};
const chains = new WeakMap<CourtTimeline, Map<number, Chain[]>>();
// (Of each game staged, the furthest on there has been.)
type Staging = { staging?: number; seams?: { since: number }[] };
const furthest = new Map<number, WeakRef<CourtTimeline & Staging>>();
const GAMES = 4;
const KEPT_MS = 35_000;
const KEPT = 10;
const MID = { x: 47, y: 25 };
// (The next part of the game on the end of it, it is another timeline, the same
// up to there - see parts.ts mergeCourt: every man goes on in what he was in, but
// where the part has changed what comes.)
const menIn = (tl: CourtTimeline & Staging): Map<number, Chain[]> => {
	let byPid = chains.get(tl);
	if (byPid) {
		return byPid;
	}
	byPid = new Map();
	const { staging } = tl;
	if (staging !== undefined) {
		const was = furthest.get(staging)?.deref();
		if (was) {
			byPid = chains.get(was) ?? byPid;
			const since = Math.min(
				Infinity,
				...(tl.seams ?? []).slice(was.seams?.length ?? 0).map((x) => x.since),
			);
			for (const [pid, list] of byPid) {
				const tr = tl.tracks.get(pid);
				for (let k = list.length - 1; k >= 0; k--) {
					const c = list[k]!;
					if (!tr || endOf(c) > since) {
						letGo(c);
					}
					c.tl = tl;
					c.tr = tr ?? c.tr;
				}
			}
		}
		furthest.delete(staging);
		furthest.set(staging, new WeakRef(tl));
		for (const id of furthest.keys()) {
			if (furthest.size > GAMES) {
				furthest.delete(id);
			}
		}
	}
	chains.set(tl, byPid);
	return byPid;
};
const chainsOf = (tl: CourtTimeline, pid: number): Chain[] => {
	const byPid = menIn(tl);
	let list = byPid.get(pid);
	if (!list) {
		list = [];
		byPid.set(pid, list);
	}
	return list;
};
// (Taught to go with the ball: over with once he is all the game's own again, so
// that the next can begin.)
const endOf = (c: Chain) =>
	Math.min(
		c.st.t0 +
			(c.sooner ? c.st.most - PAST + OVER_OUT[1] : c.st.most - 1) * FRAME_MS,
		c.left + c.over,
	);
// (All of him the network's from here to there: the game's own frames either
// side but for what it takes to go over.)
const OVER_IN = 4;
// (Begun so many frames before he is free, and gone over to from so many into
// them. Taught to go with the ball he takes up his own way sooner: what he is told
// of himself to go on from is the throw, the catch, the landing, not what the
// game's own man does standing there after it.)
const BEFORE = [4, 7] as const;
const OVER_FROM = [2, 4] as const;
const OVER_OUT = [1, 5] as const;
const shareAt = (c: Chain, f: number): number => {
	const u = (f - OVER_FROM[c.sooner]) / OVER_IN;
	const last = c.st.most - PAST;
	const v = (last + OVER_OUT[1] - f) / (OVER_OUT[1] - OVER_OUT[0]);
	const w = Math.max(0, Math.min(1, u, v));
	const on = w * w * (3 - 2 * w);
	if (c.left === Infinity) {
		return on;
	}
	const gone = (c.st.t0 + f * FRAME_MS - c.left) / c.over;
	const x = Math.max(0, Math.min(1, 1 - gone));
	return on * x * x * (3 - 2 * x);
};
const chainAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Chain | undefined => {
	const his = menIn(tl).get(pid);
	if (his) {
		for (let i = 0; i < his.length; i++) {
			const c = his[i]!;
			if (t >= c.st.t0 && t < endOf(c)) {
				return c;
			}
		}
	}
};

// The game's man at a frame of his, as the network knows men.
const FRAME = new Float64Array(N3);
// (Where his heel is off his ankle in his foot's own frame, as long as film's
// feet are; and how much further down a film's foot looks from its ankle.)
const HEEL = [-0.0514, -0.2025] as const;
const FOOT = 0.6328;
// (The cosine and the sine of it: 16 degrees.)
const TOES_COS = 0.96126;
const TOES_SIN = 0.27564;
const ANKLE = 0.325;
// A foot's toes turned up by so much (its sine: down, less than none) - about
// the line across it, as his hips have it: swung up behind him it goes on past
// straight down, and forward of it is up behind him then. (Flat on the floor
// it is turned about its own, whichever way he stands.) `foot`: made as long as
// that, his heel where a foot's is - or, not told, as long as it was, his heel
// let be.
const toesTurned = (
	X: Float64Array,
	s: number,
	sin: number,
	foot?: number,
): void => {
	const a = 30 + s * 3;
	const b = 36 + s * 3;
	let x = X[b]! - X[a]!;
	let y = X[b + 1]! - X[a + 1]!;
	let z = X[b + 2]! - X[a + 2]!;
	const long = Math.max(1e-3, Math.sqrt(x * x + y * y + z * z));
	x /= long;
	y /= long;
	z /= long;
	// (Across it, to his left.)
	let ax = -y;
	let ay = x;
	let az = 0;
	if (X[b + 2]! > TOES_LOW || Math.abs(z) > 0.6) {
		const lx = X[18]! - X[21]!;
		const ly = X[19]! - X[22]!;
		const on = lx * x + ly * y;
		ax = lx - on * x;
		ay = ly - on * y;
		az = -on * z;
	}
	const size = Math.max(1e-3, Math.sqrt(ax * ax + ay * ay + az * az));
	ax /= size;
	ay /= size;
	az /= size;
	// (Up off it.)
	const ux = y * az - z * ay;
	const uy = z * ax - x * az;
	const uz = x * ay - y * ax;
	for (let k = 0; k < (foot === undefined ? 1 : 2); k++) {
		const l = k === 0 ? (foot ?? long) : HEEL[0];
		const u = k === 0 ? 0 : HEEL[1];
		const at = k === 0 ? b : 42 + s * 3;
		const p = l * TOES_COS - u * sin;
		const q = l * sin + u * TOES_COS;
		X[at] = X[a]! + x * p + ux * q;
		X[at + 1] = X[a + 1]! + y * p + uy * q;
		X[at + 2] = X[a + 2]! + z * p + uz * q;
	}
};
const TOES_LOW = 0.3;
type Him = NonNullable<ReturnType<Game["him"]>>;
// (Written in FRAME. `by`: how his place on the floor is told.)
const asKnown = ({ sk, on, ankle, leg }: Him, by: number): void => {
	const k = LEG / leg;
	const hip = on({
		f: (sk.legL.root.f + sk.legR.root.f) / 2,
		s: (sk.legL.root.s + sk.legR.root.s) / 2,
		u: 0,
	});
	const X = FRAME;
	const at = (p: number, v: V3) => {
		const w = on(v);
		X[p * 3] = (hip.x - MID.x) * by + (w.x - hip.x) * k;
		X[p * 3 + 1] = (MID.y - hip.y) * by - (w.y - hip.y) * k;
		X[p * 3 + 2] = (w.z - ankle) * k + ANKLE;
	};
	for (const [s, arm, l] of [
		[0, sk.armL, sk.legL],
		[1, sk.armR, sk.legR],
	] as const) {
		at(s, arm.root);
		at(2 + s, arm.mid);
		at(4 + s, arm.end);
		at(6 + s, l.root);
		at(8 + s, l.mid);
		at(10 + s, l.end);
		at(12 + s, l.tip ?? l.end);
		at(18 + s, arm.tip ?? arm.end);
	}
	at(17, sk.head);
	for (let q = 0; q < 3; q++) {
		X[48 + q] = (X[q]! + X[3 + q]!) / 2;
	}
	const yaw = facingOf(X, 0);
	X[60] = X[51]! + Math.cos(yaw);
	X[61] = X[52]! + Math.sin(yaw);
	X[62] = X[53]! - 0.17;
	for (const s of [0, 1]) {
		toesTurned(X, s, -TOES_SIN, FOOT);
	}
	// (On his own feet: his legs' lengths are a hair off film's.)
	const z = Math.min(X[32]!, X[35]!);
	toLength(X, 0);
	const up = z - Math.min(X[32]!, X[35]!);
	for (let p = 0; p < N3; p += 3) {
		X[p + 2] = X[p + 2]! + up;
	}
};
const put = (game: Game, c: Chain, i: number): boolean => {
	const him = game.him(c.tl, c.tr.pid, c.st.t0 + i * FRAME_MS);
	if (!him) {
		return false;
	}
	asKnown(him, c.by);
	putFrame(c.st, i, FRAME, him.down[0], him.down[1]);
	return true;
};

// (Not every one of them asked for: those between two are on the way from the
// one to the other. Hardly going anywhere, fewer: no farther than so, from the
// first of them to the last, ft.)
const TOLD = [
	[0, 3, 6, 7],
	[0, 1, 4, 7],
] as const;
const TOLD_SLOW = [
	[0, 4, 7],
	[0, 3, 7],
] as const;
const SLOW = 2.5;
const TOLDS = TOLD[0].length;
// (Turning that much from one of them to the next, each of his points on its way straight
// from where the one has it to where the other does goes through the middle of him: half
// round in a spin he was drawn together to nothing, and out of it the other way about.
// Every one of them, then. Radians.)
const TOLD_ROUND = [0, 1, 2, 3, 4, 5, 6, 7] as const;
const ROUND_MOST = 0.9;
export const roundBetween = (
	told: readonly number[],
	faces: (i: number) => number,
): boolean => {
	let was = faces(0);
	let round = 0;
	for (let i = 1; i < PAST; i++) {
		const is = faces(i);
		round += Math.atan2(Math.sin(is - was), Math.cos(is - was));
		was = is;
		if (Math.abs(round) > ROUND_MOST) {
			return true;
		}
		if (told.includes(i)) {
			round = 0;
		}
	}
	return false;
};
const toldAt = (game: Game, c: Chain, end: 0 | 1): readonly number[] => {
	const t = c.st.t0 + (end ? c.st.most - PAST : 0) * FRAME_MS;
	const { x, y } = game.spot(c.tl, c.tr, t);
	const s = game.spot(c.tl, c.tr, t + (PAST - 1) * FRAME_MS);
	const told = (Math.hypot(s.x - x, s.y - y) < SLOW ? TOLD_SLOW : TOLD)[end];
	return game.faces &&
		roundBetween(told, (i) => game.faces!(c.tl, c.tr, t + i * FRAME_MS))
		? TOLD_ROUND
		: told;
};
// (HIS FEET GO BY HIS STEPS, though: at a run he takes one in less time than there is
// between two of those. Left to go from where the one has them to where the next does,
// both hung over the floor all the way. Each stays as it stood till it leaves the floor,
// and is there from when it comes down.)
const STEP_UP = 0.25;
// (When each that is down as he is the game's again came down: see body.ts Lands.)
const LANDS_MOST = 4;
const landsOf = (game: Game, { tl, tr, st }: Chain): Lands => {
	const end = st.most - PAST;
	const on = [0, 0] as [number, number];
	for (const k of [0, 1] as const) {
		while (
			st.down[end * 2 + k] &&
			on[k] < LANDS_MOST &&
			game.feet?.(tl, tr.pid, st.t0 + (end - on[k] - 1) * FRAME_MS)?.[k]
		) {
			on[k]++;
		}
	}
	return on;
};
const between = (game: Game, c: Chain, end: 0 | 1): void => {
	const { st, told: at } = c;
	const base = end ? st.most - PAST : 0;
	const { X, down } = st;
	for (let i = 1; i < at.length; i++) {
		const a = at[i - 1]!;
		const b = at[i]!;
		if (b - a < 2) {
			continue;
		}
		const o = at[i - 2] ?? a;
		const e = at[i + 1] ?? b;
		const [O, A, B, E] = [o, a, b, e].map((x) => (base + x) * N3) as [
			number,
			number,
			number,
			number,
		];
		const his: (readonly [boolean, boolean] | undefined)[] = [];
		for (let t = a + 1; t < b; t++) {
			his.push(game.feet?.(c.tl, c.tr.pid, st.t0 + (base + t) * FRAME_MS));
		}
		// (How long each foot stays from the one on, and from when it is as in the next:
		// none of it off the floor, or nothing known of that, neither.)
		const goes = ([0, 1] as const).map((k) => {
			const ends = [a, b].map((t) => !!down[(base + t) * 2 + k]);
			const up = his.flatMap((d, q) => (d && !d[k] ? [a + 1 + q] : []));
			const all = ends[0]! && ends[1]!;
			if (his.includes(undefined) || (up.length === 0 && ends[0] === ends[1])) {
				return { all };
			}
			return {
				all: false,
				stays: ends[0] ? (up[0] ?? b) - 1 : a,
				there: ends[1] ? (up.at(-1) ?? a) + 1 : b,
				lift: all ? STEP_UP : 0,
			};
		});
		for (let t = a + 1; t < b; t++) {
			const u = (t - a) / (b - a);
			const h = u * u * (3 - 2 * u);
			const ha = u * (1 - u) * (1 - u) * (b - a);
			const hb = -u * u * (1 - u) * (b - a);
			const T = (base + t) * N3;
			for (let q = 0; q < N3; q++) {
				const va = (X[B + q]! - X[O + q]!) / (b - o);
				const vb = (X[E + q]! - X[A + q]!) / (e - a);
				FRAME[q] = X[A + q]! * (1 - h) + X[B + q]! * h + va * ha + vb * hb;
			}
			toLength(FRAME, 0);
			for (const k of [0, 1] as const) {
				const { all, stays, there, lift } = goes[k]!;
				const on =
					stays === undefined
						? all
						: (t <= stays && stays > a) || (t >= there && there < b);
				down[(base + t) * 2 + k] = on ? 1 : 0;
				if (stays === undefined || (stays === a && there === b && !lift)) {
					continue;
				}
				const v = Math.max(0, Math.min(1, (t - stays) / (there - stays)));
				const g = v * v * (3 - 2 * v);
				const [, ...foot] = LEGS[k];
				for (const p of foot) {
					for (let q = p * 3, x = 0; x < 3; x++, q++) {
						FRAME[q] =
							X[A + q]! * (1 - g) +
							X[B + q]! * g +
							(x === 2 ? 4 * v * (1 - v) * lift : 0);
					}
				}
				legTo(FRAME, 0, k);
			}
			X.set(FRAME, T);
		}
	}
};

// THE BALL HE HAS, at a moment: on his dribble straight on across the floor from the
// top of one bounce to the top of the next, down to the floor on the way and back up
// by the one shape - behind his back, by way of the floor behind him. (The way it is
// told of men on film too: how it goes to the inch is nothing he need know.)
const BALL_R = 0.39;
const ballOf = (
	marks: readonly Mark[],
	n: number,
	t: number,
): Pick<Mark, "x" | "y" | "z"> | undefined => {
	let i = 0;
	while (i < n && marks[i]!.t <= t) {
		i++;
	}
	let a = marks[i - 1] ?? marks[0];
	let b = i < n ? marks[i]! : a;
	const down = a?.floor ? a : b?.floor ? b : undefined;
	if (a?.floor) {
		a = marks[i - 2] ?? b;
	}
	if (b?.floor) {
		b = i + 1 < n ? marks[i + 1]! : a;
	}
	if (!a || !b || n === 0) {
		return undefined;
	}
	const via = down?.behind ? down : undefined;
	const share = (from: number, to: number) =>
		to > from ? Math.max(0, Math.min(1, (t - from) / (to - from))) : 0;
	const u = share(a.t, b.t);
	let z = a.z + (b.z - a.z) * u;
	if (down) {
		const v = t < down.t ? share(a.t, down.t) : 1 - share(down.t, b.t);
		z = BALL_R + ((t < down.t ? a.z : b.z) - BALL_R) * (1 - v * v);
	}
	if (via) {
		const [p, q] = t < via.t ? [a, via] : [via, b];
		const w = share(p.t, q.t);
		return { x: p.x + (q.x - p.x) * w, y: p.y + (q.y - p.y) * w, z };
	}
	return { x: a.x + (b.x - a.x) * u, y: a.y + (b.y - a.y) * u, z };
};
// (Taken behind his back, how far behind his hips real men bounce it, of how long
// their legs are.)
export const BEHIND = 0.8 / LEG;
// (The top of a bounce of his dribble: see bounces.ts.)
const PACE_MS = 100;
const toppedAt = (
	game: Game,
	{ tl, tr, by }: Chain,
	t: number,
): { x: number; y: number; z: number; hand: -1 | 1 } | undefined => {
	const b = game.bounce?.(tl, tr, t);
	if (!b) {
		return undefined;
	}
	const { x, y } = game.spot(tl, tr, t);
	const from = game.spot(tl, tr, t - PACE_MS);
	const [fx, fy] = [from.x, from.y];
	const to = game.spot(tl, tr, t + PACE_MS);
	const pace = (500 / PACE_MS) * by;
	const { dx, dy } = topAt(
		b,
		-game.yaw(tl, tr, t),
		(to.x - fx) * pace,
		(fy - to.y) * pace,
		tr.pid * 31 + Math.round(t / 7),
	);
	return {
		x: x + dx / by,
		y: y - dy / by,
		z: b.high / by,
		hand: b.left ? -1 : 1,
	};
};
// (The next of them worked out: on the floor, only behind him.)
const markNext = (game: Game, c: Chain): void => {
	const m = c.marks[c.marked++]!;
	if (!m.floor) {
		const p = toppedAt(game, c, m.t) ?? game.inHand!(c.tl, c.tr.pid, m.t);
		m.x = p.x;
		m.y = p.y;
		m.z = p.z;
		m.hand = p.hand;
	} else if (m.behind) {
		const { x, y } = game.spot(c.tl, c.tr, m.t);
		const yaw = game.yaw(c.tl, c.tr, m.t);
		const back = BEHIND * (LEG / c.by);
		m.x = x - Math.cos(yaw) * back;
		m.y = y - Math.sin(yaw) * back;
	}
};
// The nearest of them in time (none on the floor, or not worked out yet), as a reach
// is told: his wrist over the ball, as far up as a palm on it has it; or both his
// hands round it. (Not one from so long ago, or so far on: ms.)
const HOLDS_NEAR = 600;
const nearestHeld = (
	marks: readonly Mark[],
	n: number,
	t: number,
	// (Only those in both hands, or only those that are not: either, not told.)
	both?: boolean,
): Mark | undefined => {
	let is: Mark | undefined;
	let off = HOLDS_NEAR;
	for (let i = 0; i < n; i++) {
		const m = marks[i]!;
		if (
			!m.floor &&
			Math.abs(m.t - t) < off &&
			(both === undefined || (m.hand === 0) === both)
		) {
			is = m;
			off = Math.abs(m.t - t);
		}
	}
	return is;
};
// (Those of the window that is next, not worked out yet.)
const markedTill = (c: Chain, till: number): number => {
	let n = c.marked;
	while (
		n < c.marks.length &&
		(n === 0 || c.marks[n - 1]!.t < till || c.marks[n - 1]!.floor)
	) {
		n++;
	}
	return n - c.marked;
};

// THE STEPS HE HAS WITH IT. The ball in both his hands and him on the go, he has the step
// he gathers it on and one more, and if he puts it down again, that before the second -
// and how soon it is in his hands goes by steps planned to do just that, long ones and in
// time with the ball (see possession/footsteps.ts HE GATHERS IT ON HIS STEPS). Left to
// his own, quicker ones he took four and five of them on his way to the rim with it. So
// these are the steps he takes then: over so long before he comes round to them, and for so
// long after they are his own again, ms.
const STEPS_INTO = 700;
const STEPS_ON = 400;
// (Gone from them, the step he was in the middle of is that one still: till he is down on it.)
const STEPS_STILL = 2 * FRAME_MS;
// (Going no quicker than that, ft/s, as he has it: he stands, or turns on the one foot.)
const STEPS_GOING = 2.5;
const stepsOn = (
	game: Game,
	{ tl, tr, by }: Chain,
	t: number,
): Steps | undefined => {
	const k = tl.ball.findLastIndex((s) => s.t0 <= t);
	const has = (i: number) => {
		const s = tl.ball[i];
		return s?.kind === "hold" &&
			s.pid === tr.pid &&
			s.style === "hold" &&
			!s.dead
			? s
			: undefined;
	};
	// (When he last had it so: one piece of his dribble may end another.)
	let w = Number(!!has(k));
	for (let i = k; w === 0 && i > 0; i--) {
		const gone = t - tl.ball[i]!.t0 - STEPS_STILL;
		if (gone >= STEPS_ON) {
			break;
		}
		if (has(i - 1)) {
			w = eased(Math.min(1, 1 - gone / STEPS_ON));
			break;
		}
	}
	for (let i = k + 1; w < 1; i++) {
		const s = tl.ball[i];
		if (!s || s.t0 - t >= STEPS_INTO) {
			break;
		}
		if (has(i)) {
			w = Math.max(w, eased(1 - (s.t0 - t) / STEPS_INTO));
			break;
		}
	}
	if (w <= 0) {
		return undefined;
	}
	const a = game.spot(tl, tr, t - PACE_MS);
	const [ax, ay] = [a.x, a.y];
	const b = game.spot(tl, tr, t + PACE_MS);
	const pace = (Math.hypot(b.x - ax, b.y - ay) * by * 500) / PACE_MS;
	const down = pace < STEPS_GOING ? undefined : game.feet!(tl, tr.pid, t);
	return down && { down, w };
};

// (Another man so near, hip to hip, he begins to keep to his place, and has to.)
const NEAR_FROM = 4.5;
const NEAR_ALL = 2.5;
// (Against each other, or about to be: see mover.ts pressed.)
const TOUCH_FROM = 4;
const TOUCH_ALL = 1.7;
// (How long the game's own man takes to be the network's, and back: ms.)
const OWN_MS = 300;
// (How much of a man is the game's own then, 0 to 1: of two up against each
// other, one who is where he is sent to the inch leaves it all to the other.)
const ownAt = (game: Game, tl: CourtTimeline, tr: Track, t: number): number => {
	const free = freeAt(game, tl, tr, t);
	return free ? 1 - eased(Math.min(t - free[0], free[1] - t) / OWN_MS) : 1;
};
// (Where the ball is over the floor: with whoever has it. How high says nothing.)
const BALL_Z = 3;
const marksIn = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	from: number,
	till: number,
): Mark[] =>
	handles(game)
		? game.marks!(tl, tr.pid, from, till)
				.filter(
					(m) =>
						!passesHimself() ||
						m.floor ||
						game.hands!(tl, tr, m.t) !== 2 ||
						game.tracked!(tl, tr, m.t),
				)
				.map((m) => ({ ...m, x: 0, y: 0, z: 0, hand: 0 }))
		: [];
const begun = (
	game: Game,
	tl: CourtTimeline,
	tr: Track,
	t0: number,
	frames: number,
): Chain => {
	const by = LEG / game.leg(tl, tr.pid);
	const { hoopX } = game;
	const X = (x: number) => (x - MID.x) * by;
	const Y = (y: number) => (MID.y - y) * by;
	const passes = playsIn(game, tl) !== undefined;
	// (Up for a ball he gets, he is told of that, not of a hand up at it as well.)
	const isPlay = (a: Act) =>
		playsIn(game, c.tl)
			?.get(c.tr.pid)
			?.some((p) => p.act === a) === true;
	const reachesTo = (t0: number, t1: number): Reach[] => {
		const all: Reach[] = [];
		for (const a of c.tr.acts) {
			if (!reachesIn(a) || a.t1 < t0 || a.t0 > t1 || isPlay(a)) {
				continue;
			}
			if (!reaches.has(a)) {
				reaches.set(a, reachOf(game, c.tl, c.tr, a, by));
			}
			const at = reaches.get(a);
			if (at) {
				all.push({
					t: at.t,
					left: at.left,
					...(at.both ? { both: true as const } : {}),
					at: [X(at.x), Y(at.y), at.z],
					...(at.gets === undefined ? {} : { gets: at.gets }),
				});
			}
		}
		for (const p of playsIn(game, c.tl)?.get(c.tr.pid) ?? []) {
			// (Tipped, it is all the one touch: told of as it goes.)
			if (p.t >= t0 && p.t < t1 && !(p.up === "tip" && p.kind === "board")) {
				const at = playAs(game, c.tl, c.tr, p);
				all.push({
					t: p.t,
					left: at.left,
					...(at.both ? { both: true as const } : {}),
					// (Out from him in feet of a typical man's already: see plays.ts.)
					at: [X(at.x) + at.dx, Y(at.y) + at.dy, at.z],
					...(at.way ? { way: at.way } : {}),
					...(at.laid ? { laid: true as const } : {}),
					...(at.gets === undefined ? {} : { gets: at.gets }),
				});
			}
		}
		return all.filter((r) => r.t >= t0 && r.t < t1).sort((a, b) => a.t - b.t);
	};
	const leapsTo = (t0: number, t1: number): Leap[] => {
		const all: Leap[] = [];
		const add = (leap: Leap | undefined) => {
			if (leap && leap.t >= t0 && leap.t < t1) {
				all.push(leap);
			}
		};
		for (const a of c.tr.acts) {
			if (a.jump && reachesIn(a) && a.t1 >= t0 && a.t0 <= t1 && !isPlay(a)) {
				if (!reaches.has(a)) {
					reaches.set(a, reachOf(game, c.tl, c.tr, a, by));
				}
				add(leapOf(a, by, reaches.get(a)));
			}
		}
		for (const p of playsIn(game, c.tl)?.get(c.tr.pid) ?? []) {
			// (Not a leap of his that can't be one of these: where his hands are at
			// it is looked up in the game's own man, and he, far on from where
			// anybody is worked out yet, from everybody round him. All of a part's
			// at once, the first time each man was made, stopped the picture for one
			// to three seconds just after the tip in Safari.)
			if (!leapsIn(game, p, t0, t1)) {
				continue;
			}
			if (p.kind === "finish" && p.up !== "tip") {
				add(
					finishLeap(game, p.act!, by, {
						...playAs(game, c.tl, c.tr, p),
						t: p.t,
					}),
				);
			} else if (
				p.act?.jump &&
				(p.kind === "board" ? !p.up : p.kind === "finish")
			) {
				const at = playAs(game, c.tl, c.tr, p);
				add(
					leapOf(p.act, by, { ...at, t: p.t, out: Math.hypot(at.dx, at.dy) }),
				);
			}
		}
		return all.sort((a, b) => a.t - b.t);
	};
	const threesTo = (t0: number, t1: number): FromBehind[] =>
		c.tr.acts.flatMap((a) => {
			const line =
				a.behind && a.t1 > t0 && a.t0 < t1 ? game.line!(tl, tr, a) : undefined;
			return !line || line.up < t0 || line.up >= t1
				? []
				: {
						up: line.up,
						short: (x: number, y: number, clear: number) => {
							const [dx, dy] = line.short(
								x / by + MID.x,
								MID.y - y / by,
								clear,
							);
							return [dx * by, -dy * by] as const;
						},
					};
		});
	const meetsTo = (t0: number, t1: number): Contact[] =>
		c.tr.acts
			.filter((a) => isUpAgainst(a) && a.t1 >= t0 && a.t0 <= t1)
			.flatMap((a) => {
				const m = meetingOf(c.tl, c.tr, a, (tr, at) => game.spot(c.tl, tr, at));
				if (!m) {
					return [];
				}
				const at = (t: number) => {
					const s = game.spot(c.tl, m.who, t);
					return [X(s.x), Y(s.y)] as const;
				};
				if (!likes.has(a)) {
					const him = { at: says.spot, faces: says.facing, other: at };
					likes.set(a, likeWhom(m, him, c.tr.pid));
				}
				return { ...m, at, like: likes.get(a)! };
			});
	const says: Says = {
		spot: (t) => {
			const s = game.spot(c.tl, c.tr, t);
			return [X(s.x), Y(s.y)];
		},
		facing: (t) => -game.yaw(c.tl, c.tr, t),
		ball: (t) => {
			const has = says.hands!(t);
			// (In both his hands, and nothing told of where: that is his own.)
			if (passes && has === 2 && !nearestHeld(c.marks, c.marked, t, true)) {
				return undefined;
			}
			const own = c.marked > 0 && has > 0;
			const at = own ? ballOf(c.marks, c.marked, t) : undefined;
			if (at) {
				return [X(at.x), Y(at.y), at.z * by];
			}
			const b = game.ball(c.tl, t);
			if (!b) {
				return undefined;
			}
			return [X(b.x), Y(b.y), BALL_Z * by];
		},
		// (Taught none of that: nothing.)
		hands: (t) =>
			game.inHand && !handles(game) ? 0 : (game.hands?.(c.tl, c.tr, t) ?? 0),
		...(hoopX === undefined
			? {}
			: { hoop: (side: 1 | -1) => side * hoopX * by }),
		guards: (t) =>
			game.guards?.(c.tr) ??
			onBallIn(game, c.tl, c.tr, Math.floor(t / PIECE_MS)).some(
				([a, b]) => t >= a && t < b,
			),
		// (One at a time: the shot before a man who has just caught it.)
		reach: (t0, t1) => {
			if (game.reach) {
				const r = net?.reaches ? game.reach(c.tr, t0, t1) : undefined;
				return r && { ...r, at: [X(r.x), Y(r.y), r.z * by] };
			}
			let is: ReturnType<typeof reachOf>;
			let shot = false;
			for (const a of c.tr.acts) {
				if (
					!reachesIn(a) ||
					a.t1 < t0 ||
					a.t0 > t1 ||
					(shot && a.aim === undefined && !a.handTo)
				) {
					continue;
				}
				if (!reaches.has(a)) {
					reaches.set(a, reachOf(game, c.tl, c.tr, a, by));
				}
				const at = reaches.get(a);
				const now = a.aim !== undefined || a.handTo !== undefined;
				if (
					at &&
					at.t >= t0 &&
					at.t < t1 &&
					!(is && shot === now && is.t <= at.t)
				) {
					is = at;
					shot = now;
				}
			}
			return is && { t: is.t, left: is.left, at: [X(is.x), Y(is.y), is.z] };
		},
		...(passes ? { plays: reachesTo } : {}),
		...(passes && net?.leaps ? { leaps: leapsTo } : {}),
		...(net?.meets ? { meets: meetsTo } : {}),
		...(handles(game) ? { stands: (t: number) => says.hands!(t) === 2 } : {}),
		holds: (t) => {
			const has = says.hands!(t);
			const m =
				has > 0
					? nearestHeld(c.marks, c.marked, t, passes ? has === 2 : undefined)
					: undefined;
			return (
				m && {
					t: m.t,
					left: m.hand < 0,
					...(m.hand === 0 ? { both: true as const } : {}),
					at: [X(m.x), Y(m.y), m.z * by + (m.hand === 0 ? 0 : WRIST_OVER)],
				}
			);
		},
		...(game.close && { close: (t: number) => game.close!(c.tr, t) }),
		...(game.turns && {
			turns: (t: number) => game.turns!(c.tl, c.tr, t),
		}),
		...(game.floor && {
			floor: (t: number) => {
				const f = game.floor!(c.tr, t);
				return f && { ...f, x: X(f.x), y: Y(f.y) };
			},
		}),
		...(handles(game) &&
			game.feet && { steps: (t: number) => stepsOn(game, c, t) }),
		...(game.line && { threes: threesTo }),
		near: (t) => {
			const u =
				(NEAR_FROM - game.apart(c.tl, c.tr, t)) / (NEAR_FROM - NEAR_ALL);
			const x = Math.max(0, Math.min(1, u));
			return x * x * (3 - 2 * x);
		},
		...(game.beside && {
			beside: (t: number) => {
				const s = game.beside!(c.tl, c.tr, t);
				return s && [X(s.x), Y(s.y)];
			},
		}),
		...(game.nearest && {
			touches: (t: number) => {
				const o = game.nearest!(c.tl, c.tr, t);
				const at = o && game.spot(c.tl, o, t);
				const me = game.spot(c.tl, c.tr, t);
				const off = at ? Math.hypot(at.x - me.x, at.y - me.y) : Infinity;
				const u = (TOUCH_FROM - off) / (TOUCH_FROM - TOUCH_ALL);
				const much = eased(u);
				return (
					o &&
					much > 0 && {
						much,
						own: ownAt(game, c.tl, o, t),
						spot: (q: number) => {
							const s = game.spot(c.tl, o, q);
							return [X(s.x), Y(s.y)] as const;
						},
					}
				);
			},
		}),
		...(net?.arms ? { arms: (t: number) => armsAt(net!.arms!, arms, t) } : {}),
		...(net?.arms && handles(game) && net.finishes
			? { does: (t: number) => doesAt(game, c.tl, c.tr, t) }
			: {}),
		seed: (tr.pid * 7919 + Math.round(t0)) | 0,
	};
	const st = newStretch(t0, frames, hoopX === undefined);
	const arms: Arms = newArms(says, tr.pid, t0, st.X, (PAST - 1) * N3);
	const c: Chain = {
		tl,
		tr,
		st,
		seed: says.seed,
		put: 0,
		nth: 0,
		told: TOLD[0],
		k: 0,
		sooner: handles(game) ? 1 : 0,
		by,
		says,
		marks: marksIn(game, tl, tr, t0, t0 + frames * FRAME_MS),
		marked: 0,
		seen: -Infinity,
		shown: -Infinity,
		left: Infinity,
		over: 0,
		arms,
		ends: false,
	};
	return c;
};

// The next bit of him made: a third of a millisecond, about. (One window is
// made at a time: `under`, whose.)
let under: Chain | undefined;
const drop = (c: Chain): void => {
	const list = chainsOf(c.tl, c.tr.pid);
	const i = list.indexOf(c);
	if (i >= 0) {
		list.splice(i, 1);
	}
	if (under === c) {
		under = undefined;
	}
};
// (Seen in it: over so long, not from one picture to the next. From the furthest
// on he has been looked at, for what was worked out from him there to stay so -
// but what is not made in time has been looked at right up to where he ends, and
// there is no going over in what is left: from sooner then, all of LEAVE_MS before
// that, though never before the picture.)
const LEAVE_MS = 240;
const letGo = (c: Chain): void => {
	if (c.left < Infinity) {
		return;
	}
	const made = c.st.t0 + (c.st.n - 2) * FRAME_MS;
	const from =
		c.seen === -Infinity
			? c.seen
			: Math.max(c.shown, Math.min(c.seen, made - LEAVE_MS));
	const over = Math.min(LEAVE_MS, made - from);
	if (over <= 0 || endOf(c) <= from) {
		drop(c);
		return;
	}
	c.left = from;
	c.over = over;
	if (under === c) {
		under = undefined;
	}
};
// STILL FREE WHERE IT WAS TO END: nobody looks for more than a few seconds on whether he
// is (see freeAt), and over he went there, in the middle of a run, into the game's own
// man for a tenth of a second and back out of him - every man on the floor at once, two
// men's steps laid over each other each time. He goes on as he is instead, for as long as
// he is free. (Looked at with so many windows to go; what nobody asks for any more let go
// of, so that it is no more of him however long he goes on.)
const WINDOWS_ON = 2;
const goesOn = (game: Game, c: Chain): void => {
	const { tl, tr, st } = c;
	if (c.ends || c.left < Infinity || windowsLeft(st) > WINDOWS_ON) {
		return;
	}
	const end = st.t0 + (st.most - PAST - 1) * FRAME_MS;
	const on = freeAt(game, tl, tr, end);
	const next = chainsOf(tl, tr.pid).reduce(
		(m, { st: { t0 } }) => (t0 > st.t0 ? Math.min(m, t0) : m),
		Infinity,
	);
	const most = on
		? framesIn(
				Math.min(on[1] + PAST * FRAME_MS, next, shotOf(tl, end)[1]) - st.t0,
			)
		: 0;
	if (most <= st.most) {
		c.ends = true;
		return;
	}
	// (Where he is told of his place, every so many frames, as it was.)
	const old = (c.seen - KEPT_MS - st.t0) / FRAME_MS / (2 * TOLD_EACH);
	const less = Math.max(0, Math.floor(old)) * 2 * TOLD_EACH;
	const was = st.t0 + st.most * FRAME_MS;
	longer(st, most, less);
	c.says.seed += less * SEED_EACH;
	c.arms.X = st.X;
	const gone = c.marks.findIndex((m) => m.t >= st.t0);
	const off = Math.min(c.marked, gone < 0 ? c.marks.length : gone);
	c.marks.splice(0, off);
	c.marked -= off;
	const last = c.marks.at(-1)?.t ?? -Infinity;
	c.marks.push(
		...marksIn(
			game,
			tl,
			tr,
			Math.max(was, last + 1),
			st.t0 + st.most * FRAME_MS,
		),
	);
};
const bit = (game: Game, c: Chain): void => {
	const { st } = c;
	if (c.put === 1 && c.nth === 0 && c.k === 0) {
		goesOn(game, c);
	}
	// (The first of the game's own frames, then - before the last window - the
	// last.)
	if (c.put === 0 || (c.put === 1 && c.k === 0 && lastNext(st))) {
		const end = c.put;
		if (c.nth === 0) {
			c.told = toldAt(game, c, end);
		}
		const i = c.told[c.nth]!;
		c.nth++;
		if (!put(game, c, end ? st.most - PAST + i : i)) {
			letGo(c);
		} else if (i === PAST - 1) {
			c.put = end ? 2 : 1;
			c.nth = 0;
			between(game, c, end);
			if (end) {
				st.lands = landsOf(game, c);
			}
		}
		return;
	}
	// (Where the ball is over it, first: one of them a bit.)
	if (c.k === 0 && markedTill(c, windowEnd(st)) > 0) {
		markNext(game, c);
		return;
	}
	const does = c.k === 0 ? doesTill(game, c, windowEnd(st)) : undefined;
	if (does) {
		doesMore(
			game,
			c.tl,
			c.tr,
			does.d,
			Math.min(does.to, does.d.made + DOES_BIT),
		);
		return;
	}
	under = c;
	const made = st.n;
	windowStep(net!, st, c.says, c.k++);
	if (c.k >= stepsOf(net!)) {
		c.k = 0;
		under = undefined;
		if (game.hoopX !== undefined) {
			const to = Math.min(st.n, st.most - PAST);
			legsBy(c, made, to);
			armsOwn(c, made, to);
		}
	}
};
// (Those frames as he goes on from them, too.)
const goesOnFrom =
	({ st }: Chain) =>
	(f: number) => {
		const k = f - (st.n - PAST);
		return st.raw && k >= 0 ? { X: st.raw, at: k * N3 } : undefined;
	};
// His feet over those frames where the other men's legs, as far as they are made, leave
// them room.
const legsBy = (c: Chain, from: number, to: number): void => {
	const { tl, tr, st, by } = c;
	const t0 = st.t0 + (from - 1) * FRAME_MS;
	const others: Other[] = [];
	for (const pid of menIn(tl).keys()) {
		if (pid !== tr.pid) {
			others.push((h, out) => {
				const t = t0 + (h * FRAME_MS) / 2;
				const o = chainAt(tl, pid, t);
				if (!o) {
					return false;
				}
				const f = (t - o.st.t0) / FRAME_MS;
				if (!isMade(o.st, f) || shareAt(o, f) < 0.5) {
					return false;
				}
				const i = Math.floor(f);
				legsOf(o.st.X, i * N3, (i + 1) * N3, f - i, out, 0, by / o.by);
				return true;
			});
		}
	}
	roundOthers(st.X, st.down, from, to, st.most - PAST, others, goesOnFrom(c));
};
// His arms round himself over those frames of his: not one that has the ball, and in
// and out of that over so many frames.
const FREE_IN = 3;
const armsOwn = (c: Chain, from: number, to: number): void => {
	const { st, says } = c;
	const at = (f: number) => st.t0 + f * FRAME_MS;
	const has: number[] = [];
	for (let f = from - FREE_IN; f < to + FREE_IN; f++) {
		const hands = says.hands!(at(f));
		has.push(
			hands === 0 ? 0 : hands === 1 ? (says.holds!(at(f))?.left ? 1 : 2) : 3,
		);
	}
	roundHimself(
		st.X,
		from,
		to,
		(f, yaw) => {
			const X = NOW;
			const o = f * N3;
			for (let i = 0; i < N3; i++) {
				X[i] = st.X[o + i]!;
			}
			const hx = (X[18]! + X[21]!) / 2;
			const hy = (X[19]! + X[22]!) / 2;
			return jointsOf(X, hx, hy, yaw);
		},
		(f, left) => {
			const bit = left ? 1 : 2;
			let free = 1;
			for (let k = -FREE_IN; k <= FREE_IN; k++) {
				if (has[f - from + FREE_IN + k]! & bit) {
					free = Math.min(free, Math.abs(k) / (FREE_IN + 1));
				}
			}
			return free;
		},
		goesOnFrom(c),
	);
};
const doneAt = (c: Chain): number =>
	c.st.n >= c.st.most || c.left < Infinity
		? Infinity
		: c.st.t0 + (c.st.n - 3) * FRAME_MS;

// HIM AT A MOMENT, if it is one of those: his joints as captured men's are read
// (see moves/library.ts), in the frame of `x`, `y`, `yaw` - or in his own, none
// given - and how much of him is.
export type Self = {
	j: Float32Array;
	w: number;
	x: number;
	y: number;
	yaw: number;
};
// (Nothing of him before all of the frames he comes in on are there: see put.)
const isMade = (st: Stretch, f: number) => st.n >= PAST && f + 2 < st.n;
export const shareOf = (tl: CourtTimeline, pid: number, t: number): number => {
	const c = net && chainAt(tl, pid, t);
	if (!c) {
		return 0;
	}
	const f = (t - c.st.t0) / FRAME_MS;
	return isMade(c.st, f) ? shareAt(c, f) : 0;
};
// (Which of his points each of a captured man's joints is; the two on his spine
// are so far up it: see library.ts.)
const JOINTS = [
	6, 7, 8, 9, 10, 11, 12, 13, -1, -2, 17, 0, 1, 2, 3, 4, 5, 18, 19,
] as const;
const SPINE = [0.2, 0.75] as const;
const NOW = new Float64Array(N3);
// (His right leg's knee, ankle, toes and heel, and his left's.)
const LEGS = [
	[9, 11, 13, 15],
	[8, 10, 12, 14],
] as const;
// (Where in those his toes are.)
const TOES_OF = 2;
// HIS SHOE IS LONGER THAN THE FOOT THE NETWORK KNOWS, and his ankle lower in it: hung
// down in the swing by as much, its toes were two inches further down than he had them,
// and as he left the floor they skimmed along it for a tenth of a second (real men's are
// four inches up by then). His toes as far off the floor as he has them, his ankle up by
// what that takes and his knee with it. (Still on the floor: not. The shoe is laid on it,
// see offSole in poses.ts.) `was`: how high his toes were.
const SHOE = 0.735;
// (How high the network's toes are on a foot flat on the floor, and how far the shoe's
// are over its ankle's own height then; how far up off it he is in the air.)
const TOES_STAND = 0.125;
const SHOE_STANDS = 0.294;
const TOES_OFF = 0.13;
// (That high up as they are, nobody sees them lower: his leg as he has it.)
const TOES_CLEAR = 0.5;
const shoeUp = (X: Float64Array, s: number, was: number): void => {
	const off = was - TOES_STAND;
	if (off <= 0) {
		return;
	}
	const hip = (6 + s) * 3;
	const knee = (8 + s) * 3;
	const ankle = (10 + s) * 3;
	const toes = (12 + s) * 3;
	const x = X[toes]! - X[ankle]!;
	const y = X[toes + 1]! - X[ankle + 1]!;
	const z = X[toes + 2]! - X[ankle + 2]!;
	const long = Math.max(1e-3, Math.sqrt(x * x + y * y + z * z));
	const at = X[ankle + 2]! + (SHOE * z) / long - SHOE_STANDS;
	if (at >= Math.min(off, TOES_CLEAR)) {
		return;
	}
	const u = Math.min(1, off / TOES_OFF);
	const v = Math.max(0, at / TOES_CLEAR);
	const by = (off - at) * (1 - v * v * (3 - 2 * v));
	const up = by * u * u * (3 - 2 * u);
	// (Just leaving it, his leg is as straight as he has it: it is his foot that is not
	// so far over yet.)
	const flat = Math.sqrt(x * x + y * y);
	const rest = Math.min(0, z / long + (by - up) / SHOE);
	if (flat > 1e-3) {
		const out = (long * Math.sqrt(1 - rest * rest)) / flat;
		X[toes] = X[ankle]! + x * out;
		X[toes + 1] = X[ankle + 1]! + y * out;
		X[toes + 2] = X[ankle + 2]! + long * rest;
	}
	const [kx, ky, kz] = [
		X[knee]! - X[hip]!,
		X[knee + 1]! - X[hip + 1]!,
		X[knee + 2]! - X[hip + 2]!,
	];
	const [ax, ay, az] = [
		X[ankle]! - X[hip]!,
		X[ankle + 1]! - X[hip + 1]!,
		X[ankle + 2]! - X[hip + 2]!,
	];
	const thigh = kx * kx + ky * ky + kz * kz;
	const shin = (ax - kx) ** 2 + (ay - ky) ** 2 + (az - kz) ** 2;
	for (const p of [ankle, toes, (14 + s) * 3]) {
		X[p + 2] = X[p + 2]! + up;
	}
	// (Out from the line of his hip to his ankle the way it was.)
	const d2 = Math.max(1e-3, ax * ax + ay * ay + (az + up) ** 2);
	const lies = (kx * ax + ky * ay + kz * (az + up)) / d2;
	const ox = kx - ax * lies;
	const oy = ky - ay * lies;
	const oz = kz - (az + up) * lies;
	const o = Math.sqrt(ox * ox + oy * oy + oz * oz);
	if (o < 1e-4) {
		return;
	}
	const along = (d2 + thigh - shin) / (2 * d2);
	const out = Math.sqrt(Math.max(0, thigh - along * along * d2)) / o;
	X[knee] = X[hip]! + ax * along + ox * out;
	X[knee + 1] = X[hip + 1]! + ay * along + oy * out;
	X[knee + 2] = X[hip + 2]! + (az + up) * along + oz * out;
};
// The points `X` of him as those joints, in the frame of a man at `x0`, `y0`
// facing `yaw`, all of it film's way of the floor. (`X`'s feet written over.)
export const jointsOf = (
	X: Float64Array,
	x0: number,
	y0: number,
	yaw: number,
): Float32Array => {
	// (His feet as the game's men have theirs: see put.)
	for (const s of [0, 1]) {
		const was = X[(12 + s) * 3 + 2]!;
		toesTurned(X, s, TOES_SIN);
		shoeUp(X, s, was);
	}
	const hx = (X[18]! + X[21]!) / 2;
	const hy = (X[19]! + X[22]!) / 2;
	const hz = (X[20]! + X[23]!) / 2;
	const cos = Math.cos(yaw);
	const sin = Math.sin(yaw);
	const j = new Float32Array(JOINTS.length * 3);
	for (let k = 0; k < JOINTS.length; k++) {
		const p = JOINTS[k]!;
		let x = X[p * 3]!;
		let y = X[p * 3 + 1]!;
		let z = X[p * 3 + 2]!;
		if (p < 0) {
			const v = SPINE[-1 - p]!;
			x = hx + ((X[0]! + X[3]!) / 2 - hx) * v;
			y = hy + ((X[1]! + X[4]!) / 2 - hy) * v;
			z = hz + ((X[2]! + X[5]!) / 2 - hz) * v;
		}
		x -= x0;
		y -= y0;
		j[k * 3] = (y * cos - x * sin) / LEG;
		j[k * 3 + 1] = (z - ANKLE) / LEG;
		j[k * 3 + 2] = (x * cos + y * sin) / LEG;
	}
	return j;
};
// (How fast what goes of a foot he stands on goes, at a frame of his: as it came and
// as it goes on, of those it is down in too - the slower, or, one up and one down, not.)
const onFloor = (
	was: boolean,
	came: number,
	then: boolean,
	goes: number,
): number =>
	was && then
		? came * goes <= 0
			? 0
			: Math.abs(came) < Math.abs(goes)
				? came
				: goes
		: was
			? came
			: then
				? goes
				: 0;
// A LEG BETWEEN TWO FRAMES IS A LEG STILL. Each point of it eased on its own, a foot on
// its way by the other one brings his knee closer to his hip and his ankle than the bones
// between them are long, and one still stood on as he goes on has it further. Drawn with
// bones as long as they are, that leg went down through the floor, or fell short of it, and
// all of him was put up or down by as much for a frame. So a knee too close is out where
// his thigh and his shin meet (all of that from so much too close on: a hair of it on a leg
// all but straight is a knee that jumps), and a foot too far comes along with him.
const SHRUNK = 0.03;
const boneAt = (
	X: ArrayLike<number>,
	b: number,
	d: number,
	u: number,
	p: number,
	q: number,
): number => {
	const at = (f: number) =>
		Math.sqrt(
			(X[f + p * 3]! - X[f + q * 3]!) ** 2 +
				(X[f + p * 3 + 1]! - X[f + q * 3 + 1]!) ** 2 +
				(X[f + p * 3 + 2]! - X[f + q * 3 + 2]!) ** 2,
		);
	return at(b) * (1 - u) + at(d) * u;
};
export const legWhole = (
	X: Float64Array,
	leg: readonly number[],
	thigh: number,
	shin: number,
): void => {
	const knee = leg[0]! * 3;
	const ankle = leg[1]! * 3;
	const hip = knee - 6;
	const ax = X[ankle]! - X[hip]!;
	const ay = X[ankle + 1]! - X[hip + 1]!;
	const az = X[ankle + 2]! - X[hip + 2]!;
	const kx = X[knee]! - X[hip]!;
	const ky = X[knee + 1]! - X[hip + 1]!;
	const kz = X[knee + 2]! - X[hip + 2]!;
	const up = Math.max(1e-3, Math.sqrt(kx * kx + ky * ky + kz * kz));
	const low = Math.max(
		1e-3,
		Math.sqrt((ax - kx) ** 2 + (ay - ky) ** 2 + (az - kz) ** 2),
	);
	const w = Math.min(1, (1 - (up + low) / (thigh + shin)) / SHRUNK);
	if (w <= 0) {
		const [f, g] = [thigh / up, shin / low];
		const by = [
			kx * f + (ax - kx) * g - ax,
			ky * f + (ay - ky) * g - ay,
			kz * f + (az - kz) * g - az,
		] as const;
		for (let c = 0; c < 3; c++) {
			X[knee + c] = X[hip + c]! + (X[knee + c]! - X[hip + c]!) * f;
			for (let k = 1; k < leg.length; k++) {
				X[leg[k]! * 3 + c] = X[leg[k]! * 3 + c]! + by[c]!;
			}
		}
		return;
	}
	const d2 = Math.max(1e-3, ax * ax + ay * ay + az * az);
	const lies = (kx * ax + ky * ay + kz * az) / d2;
	const ox = kx - ax * lies;
	const oy = ky - ay * lies;
	const oz = kz - az * lies;
	const o = Math.sqrt(ox * ox + oy * oy + oz * oz);
	if (o < 1e-4) {
		return;
	}
	const along = (d2 + thigh * thigh - shin * shin) / (2 * d2);
	const out = Math.sqrt(Math.max(0, thigh * thigh - along * along * d2)) / o;
	X[knee] = X[knee]! + (ax * along + ox * out - kx) * w;
	X[knee + 1] = X[knee + 1]! + (ay * along + oy * out - ky) * w;
	X[knee + 2] = X[knee + 2]! + (az * along + oz * out - kz) * w;
};
export const selfAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	frame?: { x: number; y: number; yaw: number },
): Self | undefined => {
	const c = net && chainAt(tl, pid, t);
	if (!c) {
		return undefined;
	}
	const { st } = c;
	const f = (t - st.t0) / FRAME_MS;
	if (!isMade(st, f)) {
		return undefined;
	}
	c.seen = Math.max(c.seen, t);
	const w = shareAt(c, f);
	if (w <= 0) {
		return undefined;
	}
	// (Eased through its frames.)
	const i = Math.floor(f);
	const u = f - i;
	const a = Math.max(0, i - 1) * N3;
	const b = i * N3;
	const d = (i + 1) * N3;
	const e = Math.min(st.n - 1, i + 2) * N3;
	const wa = ((-u + 2) * u - 1) * u * 0.5;
	const wb = ((3 * u - 5) * u * u + 2) * 0.5;
	const wd = ((-3 * u + 4) * u + 1) * u * 0.5;
	const we = (u - 1) * u * u * 0.5;
	const X = NOW;
	for (let q = 0; q < N3; q++) {
		X[q] =
			wa * st.X[a + q]! +
			wb * st.X[b + q]! +
			wd * st.X[d + q]! +
			we * st.X[e + q]!;
	}
	// (A foot down is still: stood till STAYS of a frame past the last it is down
	// in, and that long before the first, and eased between there and where it goes
	// - not swung on past it by the stride either side of it. His knee with it.)
	for (let s = 0; s < 2; s++) {
		const from = st.down[i * 2 + s]!;
		const to = st.down[(i + 1) * 2 + s]!;
		if (!from && !to) {
			continue;
		}
		// (Before it and after it down as well: his heel on its way up, see feetHeld.)
		const was = i > 0 && !!st.down[(i - 1) * 2 + s];
		const then = i + 2 < st.n && !!st.down[(i + 2) * 2 + s];
		const leg = LEGS[s]!;
		const knee = leg[0] * 3;
		const toe = leg[TOES_OF] * 3;
		const far = Math.sqrt(
			(st.X[d + toe]! - st.X[b + toe]!) ** 2 +
				(st.X[d + toe + 1]! - st.X[b + toe + 1]!) ** 2,
		);
		// (His foot's points: his ankle's first, half of what it moves his knee's.)
		for (let k = 1; k < leg.length; k++) {
			// (Leaving it, only his toes stay that long: his heel, and his ankle over it, are
			// on their way up by then. Held as well, they had what was left of the frame to get
			// there in, his leg out straight behind him before it and bent again after.)
			const stays = (from && to) || (from && k !== TOES_OF) ? 0 : STAYS;
			const long = 1 - stays;
			const v = Math.max(0, Math.min(1, (u - (from ? stays : 0)) / long));
			const at = v * v * (3 - 2 * v);
			const out = v * (1 - v) * (1 - v) * long;
			const into = -v * v * (1 - v) * long;
			for (let q = leg[k]! * 3, c = 0; c < 3; c++, q++) {
				const goes = st.X[d + q]! - st.X[b + q]!;
				const came = st.X[b + q]! - st.X[a + q]!;
				const next = st.X[e + q]! - st.X[d + q]!;
				// (Down out of the air and up into it, not along the floor: see soleHigh.)
				const on =
					c < 2 || (from && to) || (from ? goes < 0 : goes > 0)
						? at
						: from
							? rising(at, far, false)
							: 1 - rising(1 - at, far, true);
				const is =
					st.X[b + q]! +
					goes * on +
					(from ? onFloor(was, came, !!to, goes) : (came + goes) / 2) * out +
					(to ? onFloor(!!from, goes, then, next) : (goes + next) / 2) * into;
				if (k === 1) {
					X[knee + c] = X[knee + c]! + (is - X[q]!) / 2;
				}
				X[q] = is;
			}
		}
	}
	for (const leg of LEGS) {
		const [knee, ankle] = leg;
		legWhole(
			X,
			leg,
			boneAt(st.X, b, d, u, knee - 2, knee),
			boneAt(st.X, b, d, u, knee, ankle),
		);
	}
	const hx = (X[18]! + X[21]!) / 2;
	const hy = (X[19]! + X[22]!) / 2;
	const yaw = frame ? -frame.yaw : facingOf(X, 0);
	const x0 = frame ? (frame.x - MID.x) * c.by : hx;
	const y0 = frame ? (MID.y - frame.y) * c.by : hy;
	const j = jointsOf(X, x0, y0, yaw);
	return {
		j,
		w,
		x: hx / c.by + MID.x,
		y: MID.y - hy / c.by,
		yaw: -yaw,
	};
};

// WORKED OUT AHEAD. How far ahead of the picture each is begun and kept (ms),
// and the shortest stretch worth it.
const LEAD = 1500;
const SHORT = 1000;
// (So much of the game at a time, and the most bits that go into it: ten men
// free at once, as the ball is put in play, are each begun as there is time.)
const STEP_MS = 80;
const BITS_MOST = 16;
const SOON = 160;
// (Once begun, made as far on as anybody is asked after - the front of evaluate.ts
// frontAhead, everybody at a step REACH on from the picture: not there by then, the
// game's own man is worked out in his place, at three times what it takes to look him
// up, for the men round him to keep their heads and hands off a man who is never seen.
// It is the same work, only sooner: what is short of it made up over REACH_STEPS, no
// more than REACH_BITS a step. How far on at the most, past LEAD, FURTHER.)
const REACH = 1760;
const REACH_STEPS = 3;
const REACH_BITS = 10;
const FURTHER = 600;
// (Of the game's own frames at the end he is at, those not in yet.)
const leftOf = ({ nth, told }: Chain): number =>
	nth === 0 ? TOLDS : told.length - nth;
// How many bits till all of him that is wanted by `t` is made.
const bitsTill = (game: Game, c: Chain, t: number): number => {
	const { st } = c;
	if (doneAt(c) >= t) {
		return 0;
	}
	const more = (t - doneAt(c)) / FRAME_MS;
	const windows = Math.min(windowsLeft(st), Math.ceil(more / (FRAMES - PAST)));
	const ends = windows >= windowsLeft(st);
	const does = doesTill(game, c, t + (FRAMES - PAST) * FRAME_MS);
	return (
		(c.put === 0 ? leftOf(c) : 0) +
		(ends && c.put < 2 ? (c.put === 1 ? leftOf(c) : TOLDS) : 0) +
		windows * stepsOf(net!) -
		c.k +
		(c.marks.length > 0 ? markedTill(c, t + (FRAMES - PAST) * FRAME_MS) : 0) +
		(does ? Math.ceil((does.to - does.d.made) / DOES_BIT) : 0)
	);
};
// (How much of him there has to be past the picture, the steps looked at ahead of
// it and all: enough to go back into the game's own man on - or, him still that,
// nothing made yet, no more than is looked at.)
const needs = (c: Chain): number =>
	2 * STEP_MS + (c.st.n > PAST ? LEAVE_MS : 0);
const alive = (
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
	lead: number,
): Chain[] =>
	pids
		.flatMap((pid) => menIn(tl).get(pid) ?? [])
		.filter((c) => endOf(c) > t && doneAt(c) < t + lead)
		.sort((a, b) => doneAt(a) - doneAt(b));
// (`busy`: bits to do before his.)
const wanted = (
	game: Game,
	tl: CourtTimeline,
	pid: number,
	t: number,
	before: number,
	cut: boolean,
): Chain | undefined => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return undefined;
	}
	const soon = cut
		? -4 * FRAME_MS
		: Math.max(
				SOON,
				((before + TOLDS + stepsOf(net!)) / BITS_MOST) * STEP_MS + 2 * STEP_MS,
			);
	const lead = game.lead ?? LEAD;
	const list = chainsOf(tl, pid);
	// (The next moment he has none, within `lead` of now.)
	const none = (from: number): number => {
		let q = from;
		for (const c of list) {
			if (q >= c.st.t0 && q < endOf(c)) {
				q = endOf(c);
			}
		}
		return q;
	};
	for (let q = none(t + soon); q < t + lead; q = none(q + CHECK_MS)) {
		const on = freeAt(game, tl, tr, q);
		if (!on) {
			continue;
		}
		const shot = shotOf(tl, q);
		const was = list.reduce(
			(m, c) => (endOf(c) <= q ? Math.max(m, endOf(c)) : m),
			-Infinity,
		);
		const t0 = Math.max(
			on[0] - BEFORE[handles(game) ? 1 : 0] * FRAME_MS,
			t + soon,
			// (Nothing is seen of it yet over so many frames: see shareAt.)
			was - (handles(game) ? OVER_FROM[1] * FRAME_MS : 0),
			shot[0],
		);
		const next = list.reduce(
			(m, c) => (c.st.t0 > q ? Math.min(m, c.st.t0) : m),
			Infinity,
		);
		const frames = framesIn(
			Math.min(on[1] + PAST * FRAME_MS, next, shot[1]) - t0,
		);
		if (frames >= 2 * PAST + LEAST && on[1] - Math.max(t0, on[0]) >= SHORT) {
			if (list.length >= KEPT || (list[0] && endOf(list[0]) < t - KEPT_MS)) {
				const old = list.reduce((m, c) => (endOf(c) < endOf(m) ? c : m));
				if (endOf(old) < t) {
					drop(old);
				}
			}
			const c = begun(game, tl, tr, t0, frames);
			list.push(c);
			list.sort((a, b) => a.st.t0 - b.st.t0);
			return c;
		}
		q = Math.max(q, on[1]);
	}
	return undefined;
};
// What is to do for the men `pids` over the next step of the game from `t`, as
// bits, so many a picture: none, most steps, but what keeps each of them ahead.
// (`cut`: just cut to then - all there is of them there, at once.)
export const moverAhead = (
	game: Game,
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
	cut = false,
): (() => void)[] => {
	if (!net) {
		return [];
	}
	const lead = game.lead ?? LEAD;
	// (Not there in time: let go of, and begun again further on.)
	if (!cut) {
		for (const pid of pids) {
			for (const c of menIn(tl).get(pid) ?? []) {
				c.shown = t;
			}
		}
		for (const c of alive(tl, pids, t, lead)) {
			if (c.st.t0 <= t && doneAt(c) < t + needs(c)) {
				letGo(c);
			}
		}
	}
	const list = alive(tl, pids, t, lead + FURTHER);
	const till = t + lead;
	const most = till + FURTHER;
	let all = list.reduce((n, c) => n + bitsTill(game, c, till), 0);
	for (const pid of pids) {
		const c = wanted(game, tl, pid, t, all, cut);
		if (c) {
			list.push(c);
			all += bitsTill(game, c, till);
		}
	}
	list.sort((a, b) => doneAt(a) - doneAt(b));
	// (Half a window of somebody's in another game, or no longer wanted: these
	// first, his over again.)
	if (under && !list.includes(under)) {
		under.k = 0;
		under = undefined;
	}
	// (As many as have to be done in this step for all to be in time.)
	let bits = 0;
	if (cut) {
		bits = list.reduce((n, c) => n + bitsTill(game, c, t + STEP_MS * 7), 0);
	} else {
		let n = 0;
		for (const c of list) {
			n += bitsTill(game, c, till);
			const steps = Math.max(1, (doneAt(c) - needs(c) - t) / STEP_MS - 1);
			bits = Math.max(bits, Math.ceil(n / steps));
		}
		const short = list.reduce((n, c) => n + bitsTill(game, c, t + REACH), 0);
		bits = Math.min(
			BITS_MOST,
			Math.max(bits, Math.min(REACH_BITS, Math.ceil(short / REACH_STEPS))),
		);
	}
	return Array.from({ length: bits }, () => () => {
		if (!net) {
			return;
		}
		const c =
			under ??
			list.find((x) => doneAt(x) < most && chainsOf(tl, x.tr.pid).includes(x));
		if (c) {
			bit(game, c);
		}
	});
};
