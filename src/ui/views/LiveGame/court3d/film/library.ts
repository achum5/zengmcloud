// REAL MEN ON FILM, as the game holds them: stretches of NBA men with no ball
// in their hands, read off game film as joints (never the film itself), 15
// frames a second - each frame how he carries himself, where each foot is under
// him and whether it is down, how his path goes round about then, and how one
// frame sits next to another to go from the one to the other. Each stretch is
// two: as filmed, and its mirror image, worked out as it is read.
//
// Written by tools/court3d-film (see its README): do not edit, bake it again.
import { OFF_HOOP, OTHER, WITH } from "./pick.ts";

export const FILM_HZ = 15;
// How he carries himself, in order: the pose's own numbers (see poses.ts,
// degrees), how high his hips ride and how far they sway off his path, forward
// and to his left (a typical man's feet), his pelvis tipped, how far round
// each knee is about the line from hip to ankle (radians), his trunk bent to the side,
// and his neck: on forward of where his lean has it, and over to his left.
export const SAID = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"toeN",
	"toeF",
	"shN",
	"elN",
	"abN",
	"wrN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowN",
	"elbowF",
	"hips",
	"swayF",
	"swayS",
	"hipTilt",
	"kneeOutN",
	"kneeOutF",
	"sideBend",
	"neckOn",
	"neckBy",
] as const;
export const SAID_N = SAID.length;
export const AT = Object.fromEntries(SAID.map((n, i) => [n, i])) as Record<
	(typeof SAID)[number],
	number
>;
// (Each foot, his right then his left: how far forward of his path and to his
// left it stands, how far up off that it is, how far up on its toes - 1 all the
// way, under 0 on its heel - and which way it points off the way he faces.)
export const FOOT_N = 5;

// As the file has it before the numbers themselves.
export type FilmHead = {
	// So many frames; how many numbers say how a path goes round about one, and
	// how one sits next to another; how many groups of like frames there are.
	n: number;
	kf: number;
	kq: number;
	kc: number;
	// (How much one of each number is - and, of how he carries himself, what it is
	// off: the middle of all there is of it.)
	say: number[];
	mid: number[];
	foot: number[];
	qf: number;
	qq: number;
	qlow: number;
	qdear: number;
	// (Which way round each of those is in a mirror.)
	sgF: number[];
	sgQ: number[];
	// (How a path is summed up in the first of them - see choose.ts pathSays -
	// and what each group's middle one has.)
	W: number[][];
	centers: number[][];
	// Each stretch, one after another: how many frames, and whose.
	long: number[];
	man: number[];
	// (How long each of those men's legs are, hip to ankle, feet.)
	tall?: number[];
	// (How much one of `go` is, feet.)
	go: number;
	// (Frames of a way to have the ball past the sixteen `down` has room for: from
	// which on, how many, and which.)
	more?: [number, number, number][];
};
export type FilmLib = {
	head: FilmHead;
	n: number;
	say: Int8Array;
	foot: Int16Array;
	// (Each foot down or not, each half of the frame: a bit each.)
	down: Uint8Array;
	// (And how he has the ball: see BALL.)
	has: Uint8Array;
	// (The last frame of the stretch each is in.)
	end: Uint16Array;
	// The frames a chain may go over to, a group of like ones after another -
	// from which on each group is - and, last, those with next to nothing of
	// their stretch left and those of a pass by itself; where in that each frame
	// is. How each one's path goes, and how low he is, are in that order: they
	// are looked through end to end.
	order: Uint16Array;
	place: Uint16Array;
	start: Int32Array;
	f: Int8Array;
	low: Int16Array;
	// (What each costs to go by, over how far it goes from a man's way: the film
	// that suits nearly everybody more, so that no few of it carry them all.)
	dear: Uint16Array;
	// (And how he has the ball in it, and how far on in that he is: see codeOf.)
	ball: Uint8Array;
	// (And how far over his chest is, degrees.)
	lean: Int8Array;
	// (Each group's men alike in that: which of BALL, and OFF_HOOP on it if they
	// are among those facing the hoop in some way.)
	kind: Uint8Array;
	// (And whose film each is.)
	of: Uint16Array;
	q: Int8Array;
	centers: Float32Array;
	W: Float32Array;
	// On his dribble, frame by frame as `say` is: the way on the ball is from
	// the floor to the floor again (256 all of it), and where it came down last
	// and will next, by how far on it is: off his hips, forward and to his left.
	beat: Uint8Array;
	spot: Int8Array;
	// (Whether there is any film of jump shots in it, of other jumps, of men up
	// for the ball.)
	shots: boolean;
	leaps: boolean;
	boards: boolean;
	// (Men told as on defence, and as set for a screen.)
	guards: boolean;
	screens: boolean;
	// (Men holding each other off under the hoop: see HOLDS.)
	boxes: boolean;
	// (Men finishing at the rim, and men while the ball is dead.)
	rims: boolean;
	calm: boolean;
	// (The men on film shooting one.)
	frees: number[];
	// And how far round he faces from the way to the hoop he goes at (see
	// FACES), FACE of it each: his path told off that way, not off how he faces.
	face: Int8Array;
	// How far his path goes from one frame to the next round about then, forward
	// and to his left as he faces (see `go` above).
	go: Int8Array;
};
// No ball; on his dribble in his right hand; in his left; held, before a dribble
// or after it; in his jump shot, off his right hand or his left; a pass coming
// into his hands, or going out of them; and up off the floor without it, at a
// shot or for the ball, his right hand up, his left, or both; and up for the ball
// and down with it in his hands; and a free throw, off his right hand or his
// left. (Seen in a mirror, the other hand.)
export const BALL = {
	none: 0,
	right: 1,
	left: 2,
	held: 3,
	shot: 4,
	shotLeft: 5,
	comes: 6,
	goes: 7,
	up: 8,
	upLeft: 9,
	upBoth: 10,
	board: 11,
	free: 12,
	freeLeft: 13,
	// (Without it, and theirs: a man on defence. Any other without it is on
	// offence, or running back, or nobody can tell.)
	guards: 14,
	// (Without it, his body on another man's: set for a mate's man to run into, a
	// screen - or see HOLDS.)
	screens: 15,
	// (A finish at the rim: up off the floor with the ball in his hands and it out
	// of them at the hoop, off his right hand or his left.)
	rim: 16,
	rimLeft: 17,
	// (The ball dead, and he has nothing to do.)
	calm: 18,
} as const;
// (And told by the beat of it, as the ball is by its: set for a screen; under the
// hoop as a shot goes up, a man between him and it, his hands on him; or him
// between the man and it, holding him off with his back.)
export const HOLDS = { screen: 0, fights: 8 / 16, boxes: 12 / 16 } as const;
export const BALL_MIRROR = [
	0, 2, 1, 3, 5, 4, 6, 7, 9, 8, 10, 11, 13, 12, 14, 15, 17, 16, 18,
] as const;
export const BALLS = BALL_MIRROR.length;
// (Nothing in his hands, and up to nothing with them.)
export const isBare = (ball: number): boolean =>
	ball === BALL.none ||
	ball === BALL.guards ||
	ball === BALL.screens ||
	ball === BALL.calm;
export const bareOf = (ball: number): number =>
	isBare(ball) ? BALL.none : ball;
export const isShot = (ball: number): boolean =>
	ball === BALL.shot || ball === BALL.shotLeft;
export const isFree = (ball: number): boolean =>
	ball === BALL.free || ball === BALL.freeLeft;
export const isLeap = (ball: number): boolean =>
	ball >= BALL.up && ball <= BALL.board;
export const isRim = (ball: number): boolean =>
	ball === BALL.rim || ball === BALL.rimLeft;
export const isPass = (ball: number): boolean =>
	ball === BALL.comes || ball === BALL.goes;
// (His jump shot, and a pass out of his hands or into them: from so many frames
// before it leaves them, or is in them, told by how far on it is through BEATS
// of them. Up off the floor for his shot, his hips and his feet as if he were
// not: how high he is then is the game's to say.)
export const SHOT_FROM = 10;
export const BEATS = 16;
// (And a jump shot on till long after: men hold their hand up there, half of them
// for well over a second. The later the coarser: from so many frames after it
// leaves his hand, up to so far on - and the beat before each of them.)
const SHOT_AFTER = [
	[2, 12],
	[4, 13],
	[7, 14],
	[12, 15],
	[20, 16],
] as const;
export const SHOT_ON = SHOT_AFTER.at(-1)![0];
export const shotBeat = (x: number): number => {
	let [x0, b0] = [-SHOT_FROM, 0];
	for (const [x1, b1] of SHOT_AFTER) {
		if (x < x1) {
			return b0 + ((x - x0) * (b1 - b0)) / (x1 - x0);
		}
		[x0, b0] = [x1, b1];
	}
	return BEATS + x - x0;
};
// (And so far on in it, how many frames after that he is.)
export const shotFrame = (on: number): number => {
	let [x0, b0] = [-SHOT_FROM, 0];
	for (const [x1, b1] of SHOT_AFTER) {
		if (on < b1) {
			return x0 + ((on - b0) * (x1 - x0)) / (b1 - b0);
		}
		[x0, b0] = [x1, b1];
	}
	return x0;
};
// (His free throw, his feet on the floor all through it: from so many frames
// before he lets it go, so many of them a beat - down into his legs, up, and the
// follow-through held.)
export const FREE_FROM = 12;
export const FREE_PER = 2;
// (How far on in a jump of his he is, `x` frames on from leaving the floor, down
// again after `air` of them: a beat a frame before it and after, and so many
// from the floor to the floor, however long that is. All of his hips and feet
// as if he were not up, as in his shot.)
export const LEAP_FROM = 7;
export const LEAP_DOWN = 12;
// (Up for the ball, it is in his hands from so far on: the top of it.)
export const BOARD_HAS = 9.5;
export const leapBeat = (x: number, air: number): number =>
	x <= 0
		? LEAP_FROM + x
		: x < air
			? LEAP_FROM + ((LEAP_DOWN - LEAP_FROM) * x) / air
			: LEAP_DOWN + x - air;
// (Each way of having it, and so many BEATS on in it, in one byte: how what film
// fits him is looked for. First those with nothing in his hands; then those with
// it that he faces the hoop in some way for, from WITH; then the rest, from
// OTHER - see pick.ts. The ways told by no beat, or few, have that many.)
const BY_BEAT = [
	BALL.right,
	BALL.left,
	BALL.shot,
	BALL.shotLeft,
	BALL.rim,
	BALL.rimLeft,
] as const;
const BY_BEAT_ON = [
	BALL.comes,
	BALL.goes,
	BALL.up,
	BALL.upLeft,
	BALL.upBoth,
	BALL.board,
	BALL.free,
	BALL.freeLeft,
] as const;
const HELD_BEATS = Object.values(HOLDS).map((on) => on * BEATS);
// (None of them.)
const NO_CODE = WITH - 1;
export const codeOf = (ball: number, beat: number): number => {
	const at = BY_BEAT.indexOf(ball as (typeof BY_BEAT)[number]);
	if (at >= 0) {
		return WITH + BEATS * at + beat;
	}
	const on = BY_BEAT_ON.indexOf(ball as (typeof BY_BEAT_ON)[number]);
	if (on >= 0) {
		return OTHER + BEATS * on + beat;
	}
	if (ball === BALL.held) {
		return WITH + BEATS * BY_BEAT.length;
	}
	if (ball === BALL.screens) {
		const held = HELD_BEATS.indexOf(beat);
		return held < 0 ? NO_CODE : 3 + held;
	}
	return ball === BALL.none
		? 0
		: ball === BALL.guards
			? 1
			: ball === BALL.calm
				? 2
				: NO_CODE;
};
// (How much one of `spot` is, feet.)
export const SPOT = 0.04;
// (And one of `face`, radians.)
export const FACE = (1.5 * Math.PI) / 180;
// (Next to nothing: less than so many frames.)
const LEFT = 6;
// (In none of the groups: a pass or a catch by itself, for his arms alone - see
// passes.ts. No chain goes over to one.)
const ALONE = 255;

// Out of the file (gzipped as it is fetched: see load.ts). Every number of a
// frame is in it as a column down the frames, as how it changes from one to the
// next; two bytes' first ones all before the second.
export const readFilm = (bytes: Uint8Array): FilmLib => {
	const long = new DataView(bytes.buffer, bytes.byteOffset).getUint32(0, true);
	const head: FilmHead = JSON.parse(
		new TextDecoder().decode(bytes.subarray(4, 4 + long)),
	);
	const { n, kf, kq, kc } = head;
	let o = 4 + long;
	const end = new Uint16Array(n);
	const begins = new Uint8Array(n);
	let at = 0;
	for (const l of head.long) {
		begins[at] = 1;
		end.fill(at + l - 1, at, at + l);
		at += l;
	}
	const read = <T extends Int8Array | Int16Array>(out: T, wide: number): T => {
		const two = out.BYTES_PER_ELEMENT === 2;
		const all = n * wide;
		for (let k = 0, i = o; k < wide; k++) {
			let v = 0;
			for (let j = 0; j < n; j++, i++) {
				const d = two ? bytes[i]! | (bytes[i + all]! << 8) : bytes[i]!;
				v = begins[j] ? d : v + d;
				out[j * wide + k] = v;
			}
		}
		o += two ? 2 * all : all;
		return out;
	};
	const say = read(new Int8Array(n * SAID_N), SAID_N);
	const foot = read(new Int16Array(n * 2 * FOOT_N), 2 * FOOT_N);
	const lows = read(new Int16Array(n), 1);
	const goes = read(new Int8Array(n * kf), kf);
	const q = read(new Int8Array(n * kq), kq);
	const down = new Uint8Array(n);
	const has = new Uint8Array(n);
	for (let i = 0; i < n; i++) {
		down[i] = bytes[o + i]! & 15;
		has[i] = bytes[o + i]! >> 4;
	}
	for (const [from, many, what] of head.more ?? []) {
		has.fill(what, from, from + many);
	}
	const group = bytes.subarray(o + n, o + 2 * n);
	const costs = bytes.subarray(o + 2 * n, o + 3 * n);
	const beat = bytes.slice(o + 3 * n, o + 4 * n);
	const spot = new Int8Array(2 * n);
	for (let i = 0; i < 2 * n; i++) {
		spot[i] = bytes[o + 4 * n + i]!;
	}
	const face = new Int8Array(n);
	for (let i = 0; i < n; i++) {
		face[i] = bytes[o + 6 * n + i]!;
	}
	const go = new Int8Array(2 * n);
	for (let i = 0; i < 2 * n; i++) {
		go[i] = bytes[o + 7 * n + i]!;
	}
	const order = new Uint16Array(n);
	const place = new Uint16Array(n);
	const start = new Int32Array(kc + 1);
	const f = new Int8Array(n * kf);
	const low = new Int16Array(n);
	const dear = new Uint16Array(n);
	const ball = new Uint8Array(n);
	const lean = new Int8Array(n);
	const of = new Uint16Array(n);
	const whose = new Uint16Array(n);
	let first = 0;
	for (const [s, m] of head.long.entries()) {
		whose.fill(head.man[s]!, first, first + m);
		first += m;
	}
	const kind = new Uint8Array(kc);
	const leans = head.say[AT.lean]!;
	const upright = head.mid[AT.lean]!;
	let m = 0;
	const put = (j: number) => {
		order[m] = j;
		place[j] = m;
		low[m] = lows[j]!;
		dear[m] = (costs[j] ?? 0) * head.qdear;
		of[m] = whose[j]!;
		ball[m] = codeOf(has[j]!, (beat[j]! * BEATS) >> 8);
		lean[m] = Math.round(upright + say[j * SAID_N + AT.lean]! * leans);
		for (let k = 0; k < kf; k++) {
			f[m * kf + k] = goes[j * kf + k]!;
		}
		m++;
	};
	for (let g = 0; g < kc; g++) {
		start[g] = m;
		for (let j = 0; j < n; j++) {
			if (group[j] === g && end[j]! - j >= LEFT) {
				put(j);
			}
		}
		if (m > start[g]!) {
			const code = ball[start[g]!]!;
			kind[g] =
				has[order[start[g]!]!]! | (code >= WITH && code < OTHER ? OFF_HOOP : 0);
		}
	}
	start[kc] = m;
	for (let j = 0; j < n; j++) {
		if (end[j]! - j < LEFT || group[j] === ALONE) {
			put(j);
		}
	}
	return {
		head,
		n,
		say,
		foot,
		down,
		has,
		end,
		order,
		place,
		start,
		f,
		low,
		dear,
		ball,
		lean,
		kind,
		of,
		q,
		centers: Float32Array.from(head.centers.flat()),
		W: Float32Array.from(head.W.flat()),
		beat,
		spot,
		face,
		go,
		shots: has.includes(BALL.shot),
		leaps: has.some(isLeap),
		boards: has.includes(BALL.board),
		guards: has.includes(BALL.guards),
		screens: has.includes(BALL.screens),
		boxes: has.some((b, i) => b === BALL.screens && beat[i]! > 0),
		rims: has.some(isRim),
		calm: has.includes(BALL.calm),
		frees: [...new Set(whose.filter((_, i) => isFree(has[i]!)))],
	};
};
// Which number of his mirror image each is, and which way round.
export const SAID_MIRROR = SAID.map((n) =>
	SAID.indexOf(
		(n.endsWith("N")
			? `${n.slice(0, -1)}F`
			: n.endsWith("F") && n !== "swayF"
				? `${n.slice(0, -1)}N`
				: n) as (typeof SAID)[number],
	),
);
export const SAID_SIGN = SAID.map((n) =>
	/^(legs|twist|tilt|spin|swayS|hipTilt|sideBend|kneeOut|neckBy)/.test(n)
		? -1
		: 1,
);
