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
import { pow } from "../sameMath.ts";
import type { Kind } from "./engine.ts";

type Rng = { next: () => number };

// (How long he has it, s: the quantiles, 0, 10%, .. 100%.)
const POST_HOLD = [1.2, 2.1, 2.5, 3, 3.4, 3.8, 4.1, 4.5, 4.9, 5.6, 9.5];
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
// it shown - see postGame.ts.)
const POST_DEEPER = 1;
export const postWay = (d: number, held: number, deeper: number): number =>
	(-Math.log(5) *
		(Math.max(0, d - POST_WAY[0]! - POST_WAY[1]! * held) +
			2 * Math.max(0, deeper - POST_DEEPER))) /
	(POST_PAST[0]! + POST_PAST[1]! * held);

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
// (a hook is gone into off a man's chest, a turnaround mostly; a drop step
// ends at the rim; a floater is off the dribble), from how far out, whether
// there is time to get it to him down there, and how much he is one to. Four
// in five of NBA ones were let go 4 to 14 ft out.
const POST_ODDS: Record<Kind, number> = {
	rim: 0.5,
	post: 1.2,
	mid: 1.2,
	three: 0,
};
const POST_HOW: [RegExp, number][] = [
	[/^hook/, 2],
	[/^fade/, 1.6],
	[/^(shoot|setShot)/, 0.8],
	[/^(layup|powerLayup|dunk|finger|reverse)/, 1],
];
const POST_OUT = 15.5;
export const postOdds = (
	kind: Kind,
	anim: string,
	r: number,
	// (The trip's time to it, s.)
	trip: number,
	one: number,
): number => {
	if (r > POST_OUT || trip - POST_FIRST < POST_HOLD[1]!) {
		return 0;
	}
	const how = POST_HOW.find(([x]) => x.test(anim))?.[1] ?? 0;
	const much = Math.min(1, Math.max(0, one));
	return Math.min(0.9, POST_ODDS[kind] * how * much * much);
};
