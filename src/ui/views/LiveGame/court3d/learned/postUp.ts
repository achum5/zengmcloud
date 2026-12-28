// THE POST-UP: a play all ten know of before the pass goes in. A man thrown
// it down by the block or out on the wing, his back to his own man, who works
// him there and shoots it himself - and four mates and four defenders placed
// for that: the floor cleared for him, the help at home till he turns.
//
// The engine had none. A shot with nobody credited with a pass was played as
// NBA ones were all told, most of them drives, and its last touch came in off
// one - 10 ft from the rim, on the move, the mates cutting and screening as
// they do for a man coming down the lane - and the back-down shown was laid
// over that afterwards (postGame.ts): so he backed his man down through two of
// his own (eight whole games: a mate within 10 ft of him 33% of the time, NBA
// 5%; a second defender within 8 ft 61%, NBA 26%).
//
// So whether a shot is one is known as its trip begins - by the shot and the
// two men, postOdds - and the engine plays it as one: thrown to him that long
// before he shoots it (POST_HOLD), there (POST_R, POST_ANGLE), the rest of the
// floor laid round a man with it on the block, not a man at the rim.
//
// From 81 SportVU games of 2015-16: 645 passes caught within 18 ft of the
// rim by a man who then held it there with his own man between him and the
// rim for 1.2 s or more, 299 of them ending in his own shot, 3.7 a game.

import type { RatingKey } from "../ratings.ts";
import { toLeaveLane } from "../rules.ts";
import { pow } from "../sameMath.ts";
import type { Kind } from "./engine.ts";

type Rng = { next: () => number };

// (How long he has it, s: the quantiles, 0, 10%, .. 100%, of those long enough
// to back a man down in - one in eight had it no more than 2.3, turned and shot
// it over him.)
const POST_HOLD = [2.3, 2.6, 2.9, 3.2, 3.6, 3.9, 4.2, 4.5, 5, 5.7, 9.5];
// (How far from the rim he catches it, ft, and round it from straight out in
// front, degrees: the same.)
const POST_R = [5.5, 8.8, 10.8, 11.6, 12.7, 13.5, 14.2, 15, 15.8, 16.2, 17.5];
const POST_ANGLE = [
	20, 44.3, 52.3, 57.3, 60.5, 63.2, 66.3, 69.8, 73.1, 78.5, 88,
];

// (The side he is on when he shoots it: 93 in 100 had caught it there.)
const POST_SIDE = 0.93;
// (He works from there to where he shoots it: the longer he has it the
// farther - half of them no farther than this, ft, by how long, s, and one in
// ten more than so much past it. NBA 3.3 ft at the median with it under 2.2 s,
// 5.8 with 3 to 3.8 s, 7.4 with 5.)
const POST_WAY = [2.2, 1.1];
const POST_PAST = [2.3, 0.5];
// (The time it takes to get it to him first, s, once they are over half
// court.)
export const POST_FIRST = 3;

// Between the quantiles, at u (0..1).
const along = (row: number[], u: number): number => {
	const x = Math.min(1, Math.max(0, u)) * (row.length - 1);
	const b = Math.min(row.length - 2, Math.floor(x));
	return row[b]! + (row[b + 1]! - row[b]!) * (x - b);
};

// ONE NOBODY CALLED. Half the time a man has his back down with it his shot was
// not to be a post-up, or not to be his: his mates and the help stood round him
// as round a man driving. The floor sees one by what NBA ones were counted by:
// slow, 3.5-17 ft out, his man near him and between him and the rim. (qx, qy)
// is the way to the rim from him, ft, (mx, my) to his man, `pace` his, ft/s.
export const backsDown = (
	qx: number,
	qy: number,
	mx: number,
	my: number,
	pace: number,
): boolean => {
	const r = Math.hypot(qx, qy);
	const d = Math.hypot(mx, my);
	return (
		r > 3.5 &&
		r < LOW_RIM &&
		pace < 5 &&
		d < 4 &&
		(mx * qx + my * qy) / r > 0.8 * d - 0.4
	);
};
// (And still does this long after, tenths.)
export const BACKED_KEEPS = 3;
// (And a catch so near the rim, ft, kept so long before he shoots it, tenths,
// has his side cleared for it as a post-up's is: NBA ones kept that long had
// another mate within 10 ft 3-5% of the time.)
export const LOW_RIM = 17;
export const LOW_KEPT = 15;

// How long he has it, s: an NBA one's no longer than `most` - or undefined,
// no time for one.
export const postHold = (rng: Rng, most: number): number | undefined => {
	const u = rng.next();
	let under = 1;
	for (let k = 1; k < POST_HOLD.length; k++) {
		if (POST_HOLD[k]! > most) {
			const a = POST_HOLD[k - 1]!;
			under =
				(k - 1 + Math.max(0, (most - a) / (POST_HOLD[k]! - a))) /
				(POST_HOLD.length - 1);
			break;
		}
	}
	return under < 0.1 ? undefined : along(POST_HOLD, u * under);
};

// A place he catches it, ft, from the rim: x out in front of it, y to the
// side - `side` of it where he shoots it.
export const postCatch = (rng: Rng, side: number): [number, number] => {
	const r = along(POST_R, rng.next());
	const a = (along(POST_ANGLE, rng.next()) * Math.PI) / 180;
	const s = rng.next() < POST_SIDE ? side : -side;
	return [r * Math.cos(a), s * r * Math.sin(a)];
};

// (Fed from the wing: 10.7 ft off, nine in ten or more, 14.5 at the median,
// 19.7 nine in ten or less. What laying the man throwing it d ft off him is
// worth, logits.)
const FEED = [12.5, 16];
export const postFeed = (d: number): number =>
	-0.6 * Math.max(0, FEED[0]! - d) - 0.4 * Math.max(0, d - FEED[1]!);

// How likely (log) one so far from where he shoots it is, ft, had `held` s -
// and so much nearer the rim than there (`deeper`, ft): he backs his man in
// from it, or turns and shoots over him about where he is, never out. (A
// fadeaway from 13 ft was thrown him at 9: nothing to back down, and none of
// it shown - see postGame.ts. The 12, not NBA's 5: where he is by the time he
// has it is farther off again than where it was to be.)
const POST_DEEPER = 1;
export const postWay = (d: number, held: number, deeper: number): number =>
	(-Math.log(12) *
		(Math.max(0, d - POST_WAY[0]! - POST_WAY[1]! * held) +
			2 * Math.max(0, deeper - POST_DEEPER))) /
	(POST_PAST[0]! + POST_PAST[1]! * held);

// THERE IN TIME FOR IT. NBA men were 3.8 ft off where they caught it a second
// before, 7.5 two: down there, set on the man, before it was thrown. So he goes
// for it so far ahead, no quicker than so, ft/s, easing up to it, and changing
// how he goes no harder than so, ft/s2.
const COMES = { pace: 3.7, set: 0.3, top: 17, stop: 10, push: 13 };
export const postFar = (due: number): number =>
	COMES.top * Math.max(0, due - 0.8);
// Where he is to be h s on, going so far in that as he is, `due` s before he is
// to have it at `to` - undefined: in good time still.
export const postComes = (
	at: { x: number; y: number },
	goes: { x: number; y: number },
	to: { x: number; y: number },
	due: number,
	h: number,
): { x: number; y: number } | undefined => {
	const dx = to.x - at.x;
	const dy = to.y - at.y;
	const d = Math.max(1e-6, Math.hypot(dx, dy));
	const by = COMES.pace * Math.max(0, due - h - COMES.set);
	if (d < by) {
		return undefined;
	}
	const go = Math.min(
		d - by,
		Math.min(COMES.top, Math.sqrt(2 * COMES.stop * d)) * h,
	);
	const x = (dx * go) / d - goes.x;
	const y = (dy * go) / d - goes.y;
	const most = (COMES.push * h * h) / 2;
	const k = most / Math.max(most, Math.hypot(x, y));
	return { x: at.x + goes.x + x * k, y: at.y + goes.y + y * k };
};

// HOW MUCH HE IS ONE TO, against that man: he plays inside, bigger or
// stronger than the one on him - more so the smaller that man is.
export type Level = (pid: number, keys: RatingKey[]) => number | undefined;
export const postsOn = (
	level: Level,
	pid: number,
	man: number | undefined,
): number => {
	const L = (p: number, ...k: RatingKey[]) => level(p, k) ?? 0.4;
	const inside =
		L(pid, "ins") * 0.6 + L(pid, "stre") * 0.2 + L(pid, "hgt") * 0.2;
	const over =
		man === undefined
			? 0
			: (L(pid, "hgt") - L(man, "hgt")) * 0.6 +
				(L(pid, "stre") - L(man, "stre")) * 0.4;
	return (inside - 0.12) * 2.2 + over * 0.8;
};

// HOW HE BACKS HIM IN: so much of the way from his catch to where he shoots it
// by each tenth of the time he has it (244 NBA ones, the middle one) - set on
// him first, a dribble at a time, and a third of it in his last move.
const POST_DONE = [0, 0.13, 0.18, 0.22, 0.28, 0.33, 0.44, 0.54, 0.68, 0.85, 1];
export const postDone = (u: number): number => along(POST_DONE, u);
// (He is on that way from his catch on, whole, as a man at anything else he
// has made up his mind to is: pulls up out of the pace he caught it at, no
// harder than this, ft/s2, and works in from there. Only told every 0.4 s
// about where he was to be, among all else that moved him - his next step on
// the dribble, a man coming by him, his usual way to such a shot - he let his
// man stand him up, or was run out to the arc and in again: of 30 post-ups
// called in eight whole games 16 had no backing down in them at all.)
const POST_BRAKE = 15;
export type PostWork = {
	// (From tenth t, there and going so, ft and ft/s; there by tenth `rel`.)
	t: number;
	at: [number, number];
	v: [number, number];
	to: readonly [number, number];
	rel: number;
};
// (THREE SECONDS: no longer in the lane than this, s, on his way - down to the
// edge of it, and in from there when it is time. How far along his way it
// begins: 1, never.)
const POST_IN_LANE = 2.4;
const laneFrom = (
	a: readonly [number, number],
	b: readonly [number, number],
): number => {
	for (let k = 0; k <= 20; k++) {
		const u = k / 20;
		if (toLeaveLane(a[0] + (b[0] - a[0]) * u, a[1] + (b[1] - a[1]) * u) > 0) {
			return Math.max(0, u - 0.05);
		}
	}
	return 1;
};
// (How much of his way he has gone, s into so long at it, that much of it out
// of the lane.)
const wayDone = (s: number, all: number, out: number): number => {
	const u = s / Math.max(0.1, all);
	const edge = 1 - POST_IN_LANE / Math.max(0.1, all);
	if (out <= 0 || out >= 1 || edge <= 0 || postDone(edge) <= out) {
		return postDone(u);
	}
	const e = postDone(edge);
	return u < edge
		? (postDone(u) * out) / e
		: out + ((postDone(u) - e) * (1 - out)) / (1 - e);
};
export const postPlace = (w: PostWork, f: number): { x: number; y: number } => {
	const all = Math.max(0.1, (w.rel - w.t) / 10);
	const stop = Math.min(all / 2, Math.hypot(w.v[0], w.v[1]) / POST_BRAKE);
	const s = Math.min(all, Math.max(0, (f - w.t) / 10));
	const b = Math.min(s, stop);
	const on = stop > 0 ? b - (b * b) / (2 * stop) : 0;
	const x = w.at[0] + (w.v[0] * stop) / 2;
	const y = w.at[1] + (w.v[1] * stop) / 2;
	const k = wayDone(s - b, all - stop, laneFrom([x, y], w.to));
	return {
		x: w.at[0] + w.v[0] * on + (w.to[0] - x) * k,
		y: w.at[1] + w.v[1] * on + (w.to[1] - y) * k,
	};
};

// HIS MAN: so far off him, middle to middle, ft, between him and the rim (the
// quantiles over 360 NBA back-downs).
const POST_MAN = [1.2, 1.5, 1.7, 1.9, 2.1, 2.25, 2.4, 2.6, 2.9, 3.3, 3.8];
export const postMan = (u: number): number => along(POST_MAN, u);

// WHETHER HE BACKED HIM DOWN, as the play came out: a time he had it in there,
// facing nobody but his own man, and slow enough to set himself, with the time
// from then on for a dribble into him or more, his turn and his shot - and no
// farther to go in it than a man works another back in so long (postGame.ts,
// which shows it, asks the same). A play called as one that was not is played
// again (inGame.ts): the pass got there late, or he was run off his place.
const WORKS = {
	// (Going up so long before it is out of his hand, tenths, no farther out
	// than so, ft; in from no farther than so, no nearer; no quicker, ft/s; his
	// man no farther off.)
	up: 8,
	out: 15,
	far: 17,
	near: 4.5,
	pace: 9,
	man: 5.5,
	// (His turn, s; so long at it before, s; how fast back, ft/s; and so far in
	// the turn, ft.)
	turn: 0.65,
	least: 0.4,
	back: 2.1,
	into: 2.8,
};
export const postWorked = (
	// (His and the five on the other side's places from his catch on, ft from
	// the rim, a tenth apart.)
	him: [number, number][],
	theirs: [number, number][][],
): boolean => {
	const up = him.length - 1 - WORKS.up;
	if (up < 14) {
		return false;
	}
	const [ux, uy] = him[up]!;
	if (Math.hypot(ux, uy) > WORKS.out) {
		return false;
	}
	const from = Math.max(1, up - 42);
	let man = theirs[0]!;
	let least = Infinity;
	for (const row of theirs) {
		let d = 0;
		for (let t = from; t <= up; t++) {
			d += Math.hypot(row[t]![0] - him[t]![0], row[t]![1] - him[t]![1]);
		}
		if (d < least) {
			least = d;
			man = row;
		}
	}
	let far = Math.hypot(ux, uy);
	for (let t = up; t >= from; t--) {
		const [x, y] = him[t]!;
		const r = Math.hypot(x, y);
		far = Math.max(far, r);
		if (far > WORKS.far) {
			return false;
		}
		const vx = (x - him[t - 1]![0]) * 10;
		const vy = (y - him[t - 1]![1]) * 10;
		const pace = Math.hypot(vx, vy);
		const set = pace / 17;
		const time = (up - t) / 10 - WORKS.turn - Math.max(set, 0.3);
		if (
			time >= WORKS.least &&
			r >= WORKS.near &&
			r >= Math.hypot(ux, uy) - 1 &&
			pace <= WORKS.pace &&
			Math.hypot(man[t]![0] - x, man[t]![1] - y) <= WORKS.man &&
			Math.hypot(x + (vx * set) / 2 - ux, y + (vy * set) / 2 - uy) <=
				WORKS.back * time + WORKS.into
		) {
			return true;
		}
	}
	return false;
};

// THE FLOOR ROUND HIM. In at 4 to 8 ft with it, at work on his man, NBA men
// had their mates as far off, moving off as much, as one standing with it 8 to
// 15 ft out (mateRoom.ts: 5, 12, 23, 33, 56 and 85 in 100 under its 5th, 10th,
// 20th, 30th, 50th and 80th percentiles), and the help nearer the farther in he
// had got: as if every draw of theirs were `postHelp` (helpRoom.ts: 28 in 100
// under its 10th percentile with him 5 to 6.5 ft out, 20 at 6.5 to 8, 15 at 8
// to 11, 8 past that; held so 9 to 12). Nearer the rim than POST_IN he is at
// it.
export const POST_IN = 3.5;
export const postHelp = (u: number, r: number): number =>
	pow(u, 1 + 0.19 * Math.max(0, 11.5 - r));

// HIS SIDE OF THE FLOOR CLEARED. NBA mates left it to him: of a hundred
// post-ups, 16 mates in all within 14 ft of the rim out on his side of the lane
// as he worked, and 3 in the corner there; ours, laid round a man on his way to
// the rim, 57 and 16. So the places the four are laid, as it gets to him and as
// he shoots it, are worth so much more or less by where they are to him, in
// logits: POST_FLOOR[0 the catch, 1 the shot][how far out from the rim
// (FLOOR_X, ft)][how far across from it to his side (FLOOR_Y, ft)]. Fitted a
// round at a time to those of the 299.
const FLOOR_X = [-1.5, 5.5, 11, 17, 25];
const FLOOR_Y = [-22, -14, -7, 0, 7, 14, 22];
// prettier-ignore
export const POST_FLOOR: number[][][] = [
	[[-2.1,-2.1,-0.1,-4,-4,-4,-4],[1.2,2.6,2.7,-4,-4,-4,-2.9],[1.2,2.2,-3.2,-4,-4,-4,-4],[-1,-1.7,3,-1.5,-3.5,0.1,-3.1],[-3.1,1.4,1.2,0.3,-2.3,-2.5,-4]],
	[[-1.1,3,3,1.8,-4,-4,-4],[-0.6,0.1,3,1.8,-3.2,-4,-4],[-0.8,-0.9,3,2.8,-0.5,-4,-4],[-3.6,3,2,-2,-4,-4,-4],[-4,-2.3,-1.1,-2.2,-0.3,-3,-4]],
];
const step = (at: number[], x: number): [number, number] => {
	const v = Math.min(at.at(-1)!, Math.max(at[0]!, x));
	let b = 0;
	while (b < at.length - 2 && v > at[b + 1]!) {
		b++;
	}
	return [b, (v - at[b]!) / (at[b + 1]! - at[b]!)];
};
export const postFloor = (tab: number[][], x: number, y: number): number => {
	const [a, u] = step(FLOOR_X, x);
	const [b, v] = step(FLOOR_Y, y);
	const at = (row: number[]) => row[b]! + (row[b + 1]! - row[b]!) * v;
	return at(tab[a]!) + (at(tab[a + 1]!) - at(tab[a]!)) * u;
};

// WHETHER HIS SHOT IS ONE, nobody credited with a pass for it: by what it is
// (a hook is gone into off a man's chest, a turnaround mostly; a floater is off
// the dribble), from how far out, in or not, how long the trip has had to get
// it to him down there - and who he is. His height tells the most by far: of
// the shots NBA men got themselves inside 14 ft, theirs were post-ups 2 times
// in 100 under 6-6, 17 to 6-9, 27 to 6-11 and 34 over that, more the stronger
// they were (2,707 of them in 81 SportVU games of 2015-16, each man with his
// BBGM ratings that season; a rating point here is a logit's worth).
const POST_IS = {
	at: -2.89,
	// (The time since the ball was theirs, next to 14 s, in its log: the trip's
	// and what it takes to be over half court.)
	time: 0.79,
	over: 3,
	// (From how far out, next to 6 ft; under 4 and past 10.)
	r: 0.06,
	low: -0.28,
	far: -0.14,
	made: 0.57,
	hgt: 0.07,
	stre: 0.034,
	// (Taller than the man on him: he is looked for.)
	taller: 0.02,
};
const POST_HOW: [RegExp, number][] = [
	[/^hook/, 1.27],
	[/^fade/, 1.63],
	[/^(shoot|setShot)/, 0],
	[/^(layup|powerLayup|dunk|finger|reverse)/, -0.17],
];
const POST_OUT = 15.5;
// (How much he is one to, logits - a rating unsaid, an ordinary man's.)
type Rated = Partial<Record<RatingKey, number>> | undefined;
export const postsHim = (him: Rated, man: Rated): number => {
	const hgt = him?.hgt ?? 50;
	return (
		POST_IS.hgt * (hgt - 50) +
		POST_IS.stre * ((him?.stre ?? 50) - 50) +
		POST_IS.taller * (hgt - (man?.hgt ?? hgt))
	);
};
export const postOdds = (
	kind: Kind,
	anim: string,
	r: number,
	// (The trip's time to it, s.)
	trip: number,
	made: boolean,
	him: number,
): number => {
	const how = POST_HOW.find(([x]) => x.test(anim))?.[1];
	if (
		kind === "three" ||
		how === undefined ||
		r > POST_OUT ||
		trip - POST_FIRST < POST_HOLD[1]!
	) {
		return 0;
	}
	const s =
		POST_IS.at +
		POST_IS.time * Math.log((trip + POST_IS.over) / 14) +
		POST_IS.r * (r - 6) +
		POST_IS.low * Math.max(0, 4 - r) +
		POST_IS.far * Math.max(0, r - 10) +
		(made ? POST_IS.made : 0) +
		how +
		him;
	return 1 / (1 + Math.exp(-s));
};
