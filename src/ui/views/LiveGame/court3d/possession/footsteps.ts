import { apart, apartDone } from "../apart.ts";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import {
	LEG_KEPT,
	heelUp,
	legInto,
	legsIn,
	nearestRoom,
	OWN_ROUND,
	packGoes,
	roundOwn,
	SWING,
	swingInto,
} from "./legRoom.ts";
import { supportLoad } from "./support.ts";

// WHERE HIS FEET COME DOWN (see README.md, step 4): each step a spot on the
// floor and a time, the foot staying put on it while it is down - planned
// from the way he really goes, so the picture's legs only have to reach for
// them (and never skate).
//
// One rule places every step, at any pace, any way he goes: a foot comes
// down where it will hold him up through its time down - under him, put off
// to the side his gait spreads his feet, and off that the other way from how
// hard he is changing his going, as far as it takes to lean him into it (a
// body is a pendulum on its foot: to brake he plants it out in front and
// leans back; to cut, out wide on the far side of the turn, leaning in; to
// set off, back under him, leaning on). So a stop is braking steps out in
// front, a cut a plant out wide - a crossover if the inside foot is the one
// coming down - and a slide steps out and closes, its feet never crossing.
//
// How often a step comes is his own (gait.ts): what the picture shows of
// his going is how far apart they are. Stood, he steps only to stay under
// himself - his weight drifting off his feet, or turned from the way they
// point.

export type FootStep = {
	// 0 his right foot, 1 his left.
	foot: 0 | 1;
	// Down from t0 till t1 (ms) - t1 Infinity, still down as it ends.
	t0: number;
	t1: number;
	x: number;
	y: number;
	// Which way it points (radians).
	yaw: number;
	// A step that sets his feet for his jump (see SET FOR HIS JUMP): swung
	// in as a step is, low - not as his stride's picture has a foot come
	// through, the heel kicked up behind him on the run.
	set?: true;
	// On its way there it goes round the next man's leg: how far out of its way
	// halfway, packed (see legRoom.ts packGoes).
	round?: number;
	// Going by film that stood on that foot then: lifted this much higher than
	// that on its way there (see film/chain.ts stepsOn).
	up?: number;
};

// How he is going about it: stood, or stepping forward (walking, running),
// back (giving ground facing up), across (sliding in his stance).
export type StepMode = "stand" | "walk" | "run" | "back" | "slide";

// The ball in his hands, live (see StepIn.held): set on his pivot foot from
// `set` till it leaves them at `to` - or, had from `from`, from when his
// feet have come down `steps` times since (his gather), if that is sooner.
// (Less than none: up off the floor with it and down again on both, his steps
// used.) Fewer than GATHER_LANDS: caught not going anywhere, only a foot he had up
// as it came is his to put down - had on both, he is set as he has it.
// (Going somewhere with it: his two gather steps, the steps that come down
// after he has it.)
export const GATHER_LANDS = 2;

// (And how many of those two he may take and be off again without coming to
// a stop on them: both, thrown - gone before the next comes down - but one,
// put down on his dribble: out of his hands before his second step, as the
// rule has it.)
export type HeldSpan =
	| readonly [set: number, to: number]
	| readonly [set: number, to: number, from: number, steps: number, on: number];

// A time he plants himself to be run into: when he is, and how far each foot
// is out from under him then (feet, for a man 6 ft 6 in). (Or sits into it to
// throw his weight over with the ball: only so long about then, ms, neither
// foot ever further out from under him than `reach`, feet - see
// moves/thrown.ts.)
export type Brace = {
	at: number;
	wide: number;
	about?: number;
	reach?: number;
};
// SET ON BOTH FEET, for a while: where he has them, the way he is turned on
// them, when he should be on them and the latest he can come down on them -
// and till when he stays on them.
type SetOn = {
	feet: [Pt, Pt];
	yaw: number;
	by: number;
	end: number;
	till: number;
	// How far off from under him (feet) a foot may be as it comes down there.
	reach: number;
};
export type StepIn = {
	// Over this stretch (ms), his legs are his own to step.
	from: number;
	to: number;
	// Where his weight is over the floor (his hips) - read there and then,
	// never kept: it may hand back the same spot each time, written afresh
	// - and the way he faces.
	at: (t: number) => Pt;
	yaw: (t: number) => number;
	// Whether he is down in his stance (his feet spread wide).
	stance: (t: number) => boolean;
	// How much he is on a handler's wide base (0 to 1: see BASE_SPREAD) -
	// the man with the ball working the man in front of him.
	base?: (t: number) => number;
	// How wide he sets his feet, stood or down in his stance, next to men on
	// the middle (1: as wide as they do).
	wide?: (t: number) => number;
	// How much he stands with a hoop at his back or his side, guarding it
	// (0 to 1: see GUARD_SPREAD).
	guards?: (t: number) => number;
	// How much he is up on the man with the ball, guarding him (0 to 1: see
	// BALL_SPREAD).
	onBall?: (t: number) => number;
	// How much of his weight is on a man at his back (0 to 1: see
	// postGame.ts): it is him he goes and stops against, not his feet - set
	// under him, none of them out in front of where he pulls up.
	leant?: (t: number) => number;
	// Going across or back (see moves/slides.ts): how far ahead of his left
	// foot his right one goes (feet, for a man 6 ft 6 in), and how long the
	// stride he is starting is against his usual.
	ahead?: (t: number) => number;
	uneven?: (t: number) => number;
	// Going forward, how far off its place across him the step after the one
	// down at `t` lands: a number about 0, most within 1 of it (see STRAYS).
	strays?: (t: number) => number;
	// How much of a stroll he is on, the ball dead (0 to 1): his feet near one
	// line under him, not set apart ready for anything.
	stroll?: (t: number) => number;
	// His steps a second, going v (feet a second) that way.
	cadence: (mode: Exclude<StepMode, "stand"> | "stroll", v: number) => number;
	// How tall he is (feet).
	height: number;
	// Where his feet are as it starts, if he is coming out of something
	// (otherwise under him, set) - and whether he comes down on both as it
	// starts, under way or not (landing from a jump), rather than in stride.
	feet?: [Pt, Pt];
	set?: boolean;
	// (And coming down on both, how far off under him each is, right, left: out ahead
	// of the way he is drifting.)
	lands?: readonly [Pt, Pt];
	// Where what he is doing has his feet, stood (his right, his left), if it
	// has a stance of its own: a screen wide, his triple threat with one foot
	// back, a jab step out at his man and back. Stood, he steps to them - up
	// as it takes a foot, down where it sets it.
	own?: (t: number) => [Pt, Pt] | undefined;
	// When he is set with the ball in his hands, as the travel rule has him
	// (ms: from then till it leaves them - thrown, handed on, pushed down on
	// his dribble): his pivot foot stays put through each (see PIVOT_STRIDE).
	held?: readonly HeldSpan[];
	// And when the ball is his at all, live, from a stride before he has it:
	// he sets his feet inside the lines (see INSIDE).
	inside?: readonly (readonly [from: number, to: number])[];
	// Up off both feet as it ends (a jump shot): set on them for it.
	up?: boolean;
	// And when he starts down into that jump (ms) - his dip, on both feet:
	// set where his jump has them by then (see SET FOR HIS JUMP).
	dip?: number;
	// The times he plants himself to be run into (see SET TO BE RUN INTO), in
	// order: set on both feet through each.
	braces?: readonly Brace[];
	// Up off the floor as it ends, any way (a jump shot, a layup, a block):
	// a foot swinging through then is driven on through, not reaching down
	// for a step he never takes (see `beyond`).
	off?: boolean;
	// The legs of the men by a spot at t (see legRoom.ts), written end to end
	// into `out`, as many as it holds; said back: how many. (Only men whose own
	// steps never ask after his: see evaluate.ts legsBeside.)
	beside?: (t: number, x: number, y: number, out: Float64Array) => number;
};

const G = 32.17;
// (The path read on this grid, ms; its going and how hard that changes, each
// over about this long either side.)
const GRID = 25;
const V_OVER = 50;
const A_OVER = 100;
// Under this pace (feet a second), over the next moment (ms), he is stood:
// he steps only to stay over his feet.
const STOOD = 1.2;
const STOOD_LOOK = 300;
// Down in his stance, he slides - up to this pace (feet a second): past it
// he runs, however low he is and whichever way he faces: NBA men on film going
// 7 to 9 feet a second and quicker with their chests turned well off their way
// run it, one foot over past the other, and slide one step in five at most.
// Ours slid three in four of them, up to 11.
const STANCE_RUN = 8.5;
// Each foot this far out from the line he goes along (feet, for a man 6 ft
// 6 in - in proportion for anybody else): close in running, wider walking,
// and wide in his stance. (NBA men on film, 227 of them in two games: stood
// waiting, 1.5 ft from ankle to ankle on the middle, one in ten under .9,
// one in ten over 2.5; walking, each foot .4 out from his line; running, .2
// to .3.)
const SPREAD: Record<StepMode, number> = {
	stand: 0.75,
	walk: 0.24,
	run: 0.2,
	back: 0.42,
	slide: 0.85,
};
// (Easing about, hardly getting anywhere, a man's feet stay near as wide as he
// stands: .75 out from him on film. Walking somewhere, they come in near one
// line under him, two thirds of a foot from ankle to ankle from 3.5 feet a
// second on. Which it is goes by how far he gets, not by how fast he goes just
// now: as wide as he stands getting nowhere to speak of, half a second either
// side, close from the second of these, feet a second.)
const WALK_CLOSE = [1.5, 4.2] as const;
// (THE FASTER HE RUNS, THE NEARER ONE LINE under him, by his pace: 228
// running steps of the same men land .4 ft from ankle to ankle across his way
// at 8 ft/s, next to nothing from 13 on - ours were as wide at a sprint as at
// a jog.)
const SPREAD_RUN: readonly (readonly [pace: number, out: number])[] = [
	[7, 0.22],
	[9.5, 0.12],
	[13, 0.02],
];
// NO TWO STEPS ALIKE. Each lands a little out from its place across him or in
// from it (feet, on the middle: see StepIn.strays), running now and then over
// the line under him and past the other's; and each takes a little longer or
// less than the last, so much of how much a slide's do (see StepIn.uneven).
// (On film a third of the steps at 12 ft/s and more cross over, one in seven
// at 10, one in fifteen at a jog - so the quicker he goes, the further off -
// and one step takes 20 ms more than the next, on the middle - reading them
// off a picture some of both. Ours all landed on two rails, to a hundredth of
// a second.)
const STRAYS_WALK = 0.09;
const STRAYS_RUN: readonly (readonly [pace: number, off: number])[] = [
	[7, 0.12],
	[10, 0.16],
	[13, 0.2],
	[17, 0.3],
];
const STRAYS_MOST = 2;
const UNEVEN_OF = { walk: 0.4, run: 0.28 };
// (A step that takes longer is not all that much longer a step: so much of how
// far he goes meanwhile he comes down nearer under him for. Film's steps vary
// far more in how long they take than in how far they go.)
const UNEVEN_UNDER = 0.55;
// NOR A LIMP. Walking somewhere with his body turned off his way, his two feet
// go either side of the line he goes along, not either side of the way he
// faces: apart so, the one on the side he goes to landed a foot out ahead every
// time and the other hardly past it, a long step and a short one all the way
// (turned 30 to 45 degrees off at 4 to 7 ft/s, a step .17 ft longer than the
// next on film - ours .6). So much of that taken out of it, all of it from the
// second of these paces, feet a second.
const EVENED = 0.75;
const EVENED_PACE = [1.2, 3] as const;
// (And a foot that comes down well out ahead of the other may come down past
// it to the far side, so much of a foot for each past the first of these: as a
// man walks on over his shoulder, a few inches at most. Beside it, never.)
const PAST_FROM = 0.5;
const PAST_OF = 0.5;
const PAST_MOST = 0.1;
const GETS_OVER = 500;
// (Strolling, the ball dead, his feet land as people's do: four inches or so
// from one to the other across his line, each turned out 7 degrees.)
const STROLL_SPREAD = 0.17;
const STROLL_TOE_OUT = (7 * Math.PI) / 180;
// (In his stance, wider - a defender's stance up on the man with the ball,
// held through a possession: about as wide as his shoulders and a little
// more, not a drill's.)
const STANCE_SPREAD = 0.95;
// (Stood or easing about with the hoop at his back or his side, near it -
// guarding it, on the ball or off it: 2.2 ft from ankle to ankle on the
// middle, against 1.6 facing it. Same film.)
const GUARD_SPREAD = 1.08;
// (His weight on a man at his back, this much less of any of it: see
// StepIn.leant.)
const LEANT = 0.85;
// UP ON THE MAN WITH THE BALL, wider again (see StepIn.onBall): down over a
// base he can push off either foot of, whichever way he goes with him, short
// of running. (80 NBA men guarding the ball on film, 12-23: 2.7 ft from ankle
// to ankle across him nearly still, 2 ft and a little more easing about,
// sliding and closing on him; ours, on the feet of a man off the ball, 1.7
// and 1.3 to 1.8.)
const BALL_SPREAD: Partial<Record<StepMode, number>> = {
	stand: 1.5,
	walk: 1.1,
	back: 0.9,
	slide: 1,
};
// (As close as he sets them going so from this pace, feet a second.)
const BALL_CLOSE = 5;
// (And his feet never come together under him: as he slides, the one closing
// lands no nearer the other than this, feet.)
const BALL_LEAST = 1.4;
// (GIVING GROUND STRAIGHT BACK, quick, his feet come in: NBA men 1.2 ft apart
// across them from 6 ft/s, against 2 sliding - this much of it off, from the
// first of these paces to all of it by the second.)
const BACK_IN = 0.28;
const BACK_IN_PACE = [2, 6] as const;
// A HANDLER'S BASE, working his man (see StepIn.base): his feet well out
// past his shoulders stood over the ball, and wide of a walk's walking it
// or backing off with it - NBA handlers sizing a man up off broadcast
// replays (Pritchard, Fears, Paul) stand with their feet half again to
// twice as far apart as their shoulders are wide. (Ours stood on a man's
// feet stood about anywhere: 1.1 ft apart, under shoulders 1.3 wide, his
// knees together in front of him as he sat down over the ball.)
const BASE_SPREAD: Partial<Record<StepMode, number>> = {
	stand: 0.92,
	walk: 0.5,
	back: 0.6,
};
// (Stood on it with his feet nearer each other than this much of that - he
// walked up to where he stands - he sets them: a step out with the one
// further in, then the other if it takes it.)
const BASE_KEEP = 0.75;
// How much of a stride each foot is down (see poses.ts GAITS: a walk over
// half - a foot always down - a run under it), going slow to quick.
const DUTY: Record<"walk" | "back", [number, number]> = {
	walk: [0.65, 0.55],
	back: [0.62, 0.42],
};
// (Slow and quick, for those: feet a second.)
const DUTY_V: Record<"walk" | "back", [number, number]> = {
	walk: [3, 6.5],
	back: [2, 10],
};
// (SLIDING, by his pace, the foot he leads with and the one closing after it:
// how much of a stride each is down. A slide is a hop, not a walk to the side:
// down onto the lead foot, off it as his hips get to it - never stood up over
// it on a straight leg - both feet off the floor as the other closes, and the
// next push off that one as soon as it is down. NBA men on film, 93 slides:
// off the floor a fifth of the time at 5 ft/s, a quarter at 7.)
const DUTY_SLIDE: readonly (readonly [
	pace: number,
	lead: number,
	close: number,
])[] = [
	[2, 0.6, 0.54],
	[4, 0.53, 0.5],
	[5.5, 0.42, 0.41],
	[7, 0.35, 0.37],
	[9, 0.32, 0.37],
];
const slideDuty = (pace: number, out: number): number => {
	let i = 1;
	while (i < DUTY_SLIDE.length - 1 && pace > DUTY_SLIDE[i]![0]) {
		i++;
	}
	const [v0, l0, c0] = DUTY_SLIDE[i - 1]!;
	const [v1, l1, c1] = DUTY_SLIDE[i]!;
	const u = clamp01((pace - v0) / (v1 - v0));
	const lead = l0 + (l1 - l0) * u;
	const close = c0 + (c1 - c0) * u;
	return (lead + close + (lead - close) * out) / 2;
};
// (Running, by his pace: off the floor more than on it from a run's first
// quick steps on. NBA men on film are down on a foot .23 s at 9 to 12 feet a
// second, .2 at 12 to 15 and .17 quicker, getting going or not - ours .3, .23
// and .2, their feet left down behind them half a foot further.)
const DUTY_RUN: readonly (readonly [number, number])[] = [
	[7, 0.38],
	[10, 0.28],
	[13.5, 0.25],
	[20, 0.2],
];
// (What a table by pace says at that pace.)
const alongPace = (
	table: readonly (readonly [number, number])[],
	pace: number,
): number => {
	let [v0, a] = table[0]!;
	for (const [v1, b] of table) {
		if (pace <= v1) {
			return a + (b - a) * clamp01((pace - v0) / Math.max(1e-6, v1 - v0));
		}
		v0 = v1;
		a = b;
	}
	return a;
};
const dutyOf = (
	mode: Exclude<StepMode, "stand">,
	pace: number,
	// (Sliding, how much this foot is the one he leads with: 1, all of it; -1,
	// the one closing.)
	out: number,
): number => {
	if (mode === "slide") {
		return slideDuty(pace, out);
	}
	if (mode !== "run") {
		const [d0, d1] = DUTY[mode];
		const [v0, v1] = DUTY_V[mode];
		return d0 + (d1 - d0) * clamp01((pace - v0) / (v1 - v0));
	}
	return alongPace(DUTY_RUN, pace);
};
// HOW LONG A FOOT TAKES TO GET THERE. Up off one spot and down on the next, it
// is no quicker than men's feet are over that far: a short step a quick one, a
// long one half a second, whatever pace he goes at (NBA men on film, 1500
// steps at 0 to 20 feet a second: hardly a tenth quicker running than walking).
// Feet from the one spot to the other, for a man 6 ft 6 in, then the ms it is
// up at least: one step in five of theirs is no longer. (Ours was .18 s for a
// step of a foot or of four: a foot left till late, then snatched into place
// at 20 feet a second under a man walking at 3.)
const SWING_TAKES: readonly (readonly [number, number])[] = [
	[0, 90],
	[1, 120],
	[2, 200],
	[3, 285],
	[4, 350],
	[5, 395],
	[6, 425],
	[8, 460],
	[11, 500],
];
const swingTakes = (feet: number): number => {
	let i = 1;
	while (i < SWING_TAKES.length - 1 && feet > SWING_TAKES[i]![0]) {
		i++;
	}
	const a = SWING_TAKES[i - 1]!;
	const b = SWING_TAKES[i]!;
	return a[1] + (b[1] - a[1]) * clamp01((feet - a[0]) / (b[0] - a[0]));
};
// (Run through to where it lands on his own beat, a runner's: as long at
// least, whatever it takes - or no more than a moment's.)
const SWING_LEAST = 180;
const SWING_LEAST_RUN = 230;
// (A first guess at how far off a foot comes down from under him, feet - to
// tell whether there is any need to look.)
const SWING_GUESS = 1;
// (Off both feet, across or back, so long at the most for it, ms.)
const OFF_BOTH = 80;
// And down at least this long, once down (ms): a foot that comes down only
// to go straight back up - a quick step round in a turn - touches the floor
// for a moment, not for none (its heel flat as it lands and up on its toes
// the frame after).
const DOWN_LEAST = 110;
// (Set on both feet at least this long before he goes up off them, ms.)
const UP_SET = 90;
// UP OFF A STEP. On the run a man is off the floor between his steps: going up
// - a layup, a dunk, a block, a board - he goes up off one, never from the
// air between two. So over his last few he times them to it, each a little
// longer or quicker than his own, as a jumper finds his mark: the last comes
// down out in front of him, he goes over it, and he is up off it as he is well
// past - his hips going OFF_OVER feet over it while it is down (a man 6 ft 6
// in; no quicker than a sprinter's foot, no longer than a slow plant's, ms), the
// first OFF_UNDER of them before he is over it. (Ours went up wherever his
// stride had him: in 4 of 10 finishes at the rim nothing under him for up to
// a quarter of a second before, both legs trailing.)
const OFF_OVER = 3.2;
const OFF_DOWN = [130, 260] as const;
const OFF_UNDER = 0.5;
// (Timed over this many steps, each this much quicker or longer at the most;
// one already down does, that he is no more than so far over by then, feet.)
const OFF_STEPS = 4;
// (One more of them, quicker, rather than each longer - at a run his strides
// are as long as they go - but for so much of one left over.)
const OFF_SPARE = 0.12;
const OFF_QUICK = 0.7;
const OFF_LONG = 1.35;
const OFF_ON = 4.8;
// (Nor any longer down than this; and not one with less time down left than
// this, ms.)
const OFF_MOST = 400;
const OFF_LEAST = 80;
// (Going at least this fast as he goes up, feet a second.)
const OFF_FROM = 5;
// (Another step first, if there is this much of one's time for it.)
const OFF_ROOM = 0.6;
// SET FOR HIS JUMP. A man goes down into a jump off both feet - a jump
// shot's dip - with both of them down, where the jump has them: square
// under him, about as far apart as his shoulders, the ball of one a few
// inches ahead of the other's (a shooting coach's side-on demonstration,
// UcnB9e5O5NY: feet side by side all through the dip, the knees bent some
// 60 to 70 degrees). His last steps put them there - a 1-2, the second foot
// down SET_Q after the first (or a hop, both together), by the time he
// starts down - or, coming in quick, later: his hips pass over his feet
// from SET_REACH (feet) behind them as they come down to as far past them
// as he leaves the floor (a man pulling up off a run plants them out in
// front of him, dips over them and goes up off them a little behind him -
// in a quick 1-2 at the end, not stood on them a long way out in front
// while he runs on over them). Never a step through the dip on both feet -
// down on one leg while the other swings through from his stride, a lunge
// - nor feet left as his stop's stagger, one far ahead of the other.
// Where: under him halfway through his time on them, as his jump's own
// picture has them (see StepIn.own) - laid square to the way he faces as he
// goes up off them, and pointing that way: a man come round to the rim for
// a jumper off the catch steps round into it, his feet set to the rim
// before he goes down (see evaluate.ts SQUARED UP BEFORE HE GOES DOWN), not
// left pointing at the pass while his hips come round over them.
const SET_Q = 160;
const SET_REACH = 0.9;
// (A foot stepping into it is up at least this long, ms - quicker than a
// stride's swing, as a 1-2 is - and the second down at least SET_HOP after
// the first: a hop, near enough together.)
const SET_SWING = 110;
const SET_HOP = 40;
// (Stood, he sets them from this long before he must be set, ms - a step
// at a time, the further off first.)
const SET_LOOK = 900;
// Stood: his weight further than this (feet) off the middle of his feet, or
// turned more than this from the way they point, and he steps (a step this
// long, ms) - the foot whose place under him is the further off.
const STAY_OVER = 0.4;
// (Or this much of how far apart they are across him, if that is more.)
const STAY_WIDE = 0.24;
// (And his feet nearer together than this much of how wide he means to stand,
// or further apart: a step to put them there.)
const SETTLE_OUT = 0.72;
const SETTLE_IN = 1.45;
const STAY_TURN = (35 * Math.PI) / 180;
const SET_STEP = 260;
// SET TO BE RUN INTO. A man setting a screen comes down on both feet, far
// apart square across the other man's way, before he is there - and stays on
// them till that is over, however his weight goes over them: in over the near
// one to meet him, across toward where he goes next. His hips never stop dead
// (a big man at an NBA screen is still easing on at 2 to 3 feet a second), and
// a man who stepped to stay over his feet shuffled through the hit on feet a
// foot and a half apart. So: the longest he is within reach of the one base
// round the moment he is hit - his hips no further from either foot across him
// than BRACE_REACH, no further ahead of the line between them or behind it
// than BRACE_ON (feet, for a man 6 ft 6 in), turned no further off it than
// BRACE_TURN - that base as wide as he sets it, or, going too fast for that,
// drawn in as far as BRACE_IN of it, for BRACE_LEAST ms or more; no longer than
// BRACE_BEFORE ahead of it nor BRACE_AFTER on. (Going on faster than that he
// never sets himself: he runs by.)
// A foot comes down on it from as far off as he stays on it - out ahead of
// him, his weight still on its way: he is planted from the first moment his
// legs span it, not only once he is over the middle of it. (A foot that had to
// be as near under him as any step's, REACH_MOST, came down on a base that wide
// just as he was hit.) At NBA screens on film both feet are down some 0.3 s
// before he is hit and as long after: his hips over one foot, the other leg
// long behind them, his shoulders and hips turned well off his feet as he opens
// up to go.
const BRACE_REACH = 2.5;
const BRACE_ON = 1;
const BRACE_TURN = (60 * Math.PI) / 180;
const BRACE_IN = [1, 0.85, 0.7];
const BRACE_LEAST = 300;
const BRACE_BEFORE = 900;
const BRACE_AFTER = 800;
// (Both down so long before it is over, at the latest.)
const BRACE_DOWN = 180;
// (Turned - either foot so far off the way he will face as it comes down -
// quicker: a step this long, and the next as soon after. A body turning
// where it stands steps round with it, a foot at a time, the one on the
// side it turns to first - not left stood on feet that point the old way
// till its legs are across each other.)
const TURN_STEP = 200;
const TURN_EVEN = (10 * Math.PI) / 180;
// (Going, a foot steps round before he is turned this far off it. As far as
// men's feet come round from one step to the next on film, all but one step
// in ten: 80 to 90 degrees - their steps no quicker for it than for any
// other.)
const TURN_LAND = (80 * Math.PI) / 180;
// Stepping any way but running, a foot stays to its own side of the other,
// at least this far (feet, for a man 6 ft 6 in) - sliding, in his stance,
// further: his feet closing, never together.
const SIDE_LEAST = 0.3;
const SLIDE_LEAST = 0.5;
// Stood in a stance of his move's own (see StepIn.own): a foot further than
// this from where it has it (feet, for a man 6 ft 6 in) steps there - looked
// at so far ahead (ms), as a step takes that long to get there. It comes down
// once his move has it still (moving under OWN_STILL feet a second), a swing
// at least on (ms), and no later than so long. And a foot down stays down at
// least so long (ms) before it steps again.
const OWN_OFF = 0.35;
const OWN_AHEAD = 100;
const OWN_STILL = 1;
const OWN_SWING = [150, 320] as const;
const OWN_STAY = 120;
// Pulling up, his last step going comes down this far (feet) out in front of
// where he stops - the other then set as far behind it.
const STAGGER = 0.55;
// (No further out from under him than this, feet, as it comes down.)
const STAGGER_REACH = 1.9;
// Sliding, his steps a second by how fast he goes (feet a second): as NBA
// men's on film going across the way they face (331 whole strides) - long
// pushes, no quicker past a jog's pace, each one further. (Ours went up to
// 5.5 a second: pattering.)
const SLIDE_RATE: readonly (readonly [number, number])[] = [
	[1, 1.9],
	[2, 2.3],
	[3, 2.6],
	[4, 3],
	[5.5, 3.16],
	[12, 3.25],
];
// SLIDING, HIS STEPS ARE NOT EVEN. His lead foot comes down out in front of
// him and he goes on over it, the other closing in behind only as he is past
// it - and off that one he is straight out onto his lead again: the closing
// foot down this share of a stride after the lead one, and the lead one the
// rest of it after that (film, 142 slides at 2 to 11 feet a second: .62 to
// .69 at every pace). And both feet a little behind where his hips are over
// them (feet) - pushing him along, not walked over.
const SLIDE_CLOSE = 0.65;
const SLIDE_BEHIND = 0.2;
// Leaned only so much of that, though - as far as he is drawn leaning, his
// body tipped over his feet and his trunk into it (see tipAt, driven and
// banked in evaluate.ts), not a whole pendulum's lean under a body drawn
// up straight: his feet strung out behind him getting going, off to one
// side of him on a bend and across each other from one step to the next.
// And no further than this (feet off under him): what is left of a pull
// harder than that he takes on more steps.
const LEAN_SHARE = 0.55;
// Walking or running the way he faces, though, as NBA men's feet come down
// on film (790 steps, two games): pulling up, his feet go out in front of
// him this much of it (LEAN_BRAKE); pushed across, out to that side
// LEAN_TURN of it; and getting going they are hardly further behind him than
// at an even pace (LEAN_GO) - he is over them, low, his trunk into it, and
// drives off them - not strung out a yard behind him, his legs straight.
const LEAN_BRAKE = 0.28;
const LEAN_GO = -0.1;
const LEAN_TURN = 0.44;
// (Running round a bend, the foot on the outside of it goes out for all of
// that and the one on the inside comes in for only this much of it: over the
// line under him now and then, as one step in four of theirs is on a bend, not
// every other one.)
const LEAN_INSIDE = 0.35;
// And on a wider base the harder he is pushed, whichever way: this much
// further out to either side (feet) by the second of PUSHED (ft/s a second),
// from the first - most on the last steps of a stop, set wide to hold him.
const PUSHED_SPREAD = { walk: 0.5, run: 0.12 };
// (Running, hardly: he leans into a cut off feet as near one line as ever.)
const PUSHED = [3, 8] as const;
// (Running, from harder than that: his feet stay near the one line through
// the little pushes any run is made of, and go out only as he drives or cuts.)
const PUSHED_RUN = [6, 11] as const;
// (Stood out of a stop, his feet stay as wide as he set them pulling up: off
// how hard he did over this long before, ms - 2 ft and more from one to the
// other on film half a second after, against 1.5 stood waiting. No further
// out than BRACED_MOST, a side.)
const BRACED_OVER = 450;
const BRAKED_SPREAD = 0.8;
const BRACED_MOST = 1.1;
// (And come in from there only little by little, over this long, ms.)
const BRACED_FOR = 1600;
// PULLING UP, HIS FEET GO OUT IN FRONT OF HIM: leaned back off how hard he
// brakes - this much of what it takes to balance it, up to SLIDE_MOST ahead of
// where he would have set it (feet) - turned side on to his way, the back foot
// too.
const SLIDE_BRAKE = 0.8;
const SLIDE_MOST = 1.4;
// (And stood out of it, this far ahead of his hips, feet: both of them, and the
// one on the side he was going so much of its way out further.)
const REST_AHEAD = 0.3;
const REST_APART = 1;
// HE STOPS ON TWO: pulling up hard - TWO_HARD ft/s a second and more, from no
// quicker than TWO_PACE, to where he stops within TWO_LOOK - he doesn't patter
// in over short steps: a foot out in front for it as he comes within TWO_FROM
// (feet) of there, up to TWO_LATE of a step later than it was due; the other
// down TWO_Q after, as long as it takes him to bring it up, by TWO_AFTER past
// his stop at the latest; and both stay.
// NBA men take two steps from 6 ft/s to a stand, ours took three and four.
// (The foot he is on ahead of there by TWO_HOLDS holds him already: only the
// other to come.) Times in ms.
const TWO_HARD = 8;
const TWO_PACE = 9;
const TWO_LOOK = 650;
const TWO_FROM = 1;
const TWO_LATE = 0.9;
const TWO_Q = 150;
const TWO_AFTER = 300;
const TWO_HOLDS = 0.3;
const SIDE_KEEP = 0.4;
const LEAN_MOST = 0.9;
// And no further out from under him, as a foot comes down, than this (feet):
// about half as far as his leg is long (a hard stop's plant - further, and
// his hips would have to sink a long way down to get to it).
const REACH_MOST = 1.7;
// (One foot set up ahead of the other as he slides, no further than this.)
const AHEAD_REACH = 1.4;
// (Nor kept to its own side of the other further out than this.)
const SIDE_REACH = 1.7;
// A foot down holds him only till his hips are this far past it (feet):
// then it is up - and, running, the other down no more than so long after
// (ms). (Looked for so far ahead, ms.) Running, further: a runner pushes
// off a foot well behind him, his leg all but straight (see UNDER_RUN).
// (Walking, one step in twenty of men's on film is as far behind as this.)
const TRAIL = 1.85;
const TRAIL_RUN = 2.4;
const trailOf = (mode: StepMode) => (mode === "run" ? TRAIL_RUN : TRAIL);
const FLIGHT_MOST = 160;
const OUTRUN_LOOK = 2000;
// Walking or running, under him before halfway through its time down (a share
// of it): he comes down on it less out in front than he leaves it behind. (NBA
// men walking at 3 to 7 feet a second set a foot down .8 to 1.1 feet out in
// front, not half of how far they go over it - ours, further out, let their
// hips down to every step.)
const UNDER = 0.44;
// Running, under him hardly a third of the way through it: as people run,
// a foot comes down a little out in front of his hips (about a foot, for a
// typical player) and is behind him most of its time down, leaving the
// floor well back - not reached out in front on a straight leg, his hips
// dropping to get to it, and up off the floor under him on a bent one
// (see poses.ts GAITS: a run's foot lands this share out in front, too).
const UNDER_RUN = 0.35;
// (His weight this high, as a share of his height: what he leans on.)
const HIPS = 0.55;
// Walking under this pace (feet a second), running from it - or going it
// as the step to come comes down: getting going hard, the step after a
// walking one is a running one (a foot down a run's short time, not a
// walk's, out in front of him only as far as a runner's).
const RUN_FROM = 7.2;
// Walking or running, his legs - his hips, his toes, his feet put out to
// either side of them - go the way he goes from this pace on (feet a
// second), and the way he faces up to so much: part the way round between.
// (Not his toes one way and his feet set off to either side of another:
// his hips turn with his feet - see hipsOver in evaluate.ts - and over
// feet set out square to some other way his feet would be across each
// other under them.)
const POINT_FROM = 2;
const POINT_WITH = 5;
// But never further round off the way he faces than LEGS_OFF_FACE: going
// off to one side of where he faces - a jog over with his chest on the ball,
// say - his hips and legs come round with his body, his feet carrying him
// across at an angle, as NBA players' do on film (hips 45-60 degrees off the
// way they go at 4-10 feet a second, shoulders a median 11 further round at
// a run - about what a stride's own swing makes). Not his legs run straight
// down the way he goes and his shoulders screwed round 50 degrees on his
// hips to the ball.
const LEGS_OFF_FACE = (10 * Math.PI) / 180;
// (Only so far round, though: not after a way more than POINT_OFF_MOST off
// the way he faces, eased off over the POINT_OFF_EASE before that.)
const POINT_OFF_MOST = (110 * Math.PI) / 180;
const POINT_OFF_EASE = (40 * Math.PI) / 180;
// Going across the way he faces - further off it than the first of these
// (radians), not as far as the second - under SLIDE_UNDER feet a second, he
// slides: steps out and closes, his feet pointing the way he faces. (Drawn
// as push steps, up on his feet out of his stance - see stepsOf in
// evaluate.ts. Quicker than that he runs across, as men do: see STANCE_RUN.)
export const SLIDE_UNDER = 8;
export const SLIDE_OFF = [Math.PI * 0.3, Math.PI * 0.72] as const;
// Toes turned out (radians): a little going, more in his stance.
// (The same men: 14 to 17 degrees on the middle, stood or going.)
const TOE_OUT = (14 * Math.PI) / 180;
const TOE_OUT_STANCE = (16 * Math.PI) / 180;
// A foot comes down no further round off the way he faces as it lands than
// so far out (radians), or in across him: not set down pointing where he
// will be going once he has come round, behind him as he still faces the old
// way - down as far round as his hips turn over it, to turn on round on its
// ball as he comes round over it.
const LAND_OUT_MOST = (80 * Math.PI) / 180;
const LAND_IN_MOST = (60 * Math.PI) / 180;
// And turned in toward the other foot down - its toes round in front of
// the other's - no further than the two of them drawn turned in under his
// hips as far as feet go (FOOT_IN_MOST in poses.ts, each): round further,
// both are drawn turned back out on their balls, their heels swung in under
// him, the one leg into the other. (Coming round walking, as people do, the
// foot on the side he turns to steps out round first, and the other closes
// after it - not swung round in across in front of it.)
const PAIR_IN_MOST = (20 * Math.PI) / 180;
// HIS PIVOT FOOT, set with the ball in his hands (see StepIn.held), as the
// rule has it: on both feet as he is set, the first he lifts is free and
// the other stays put till the ball leaves his hands (on one, that one;
// on neither, the first down). The free foot steps round it - his pivot,
// his jab, his step through - set so his hips are over the middle of the
// two, no further out from it than this (feet, for a man 6 ft 6 in): not
// both feet stepped round under him to stay over them, or a walk with it.
// (His hips gone further than PIVOT_FREE off it, whatever has him going on
// with the ball, it comes up after all: not a leg stretched out behind
// him.)
const PIVOT_STRIDE = 3.2;
const PIVOT_FREE = 2.8;
// (Where he can, planted no further than this from his hips all the time he
// has it, feet.)
const PIVOT_EASY = 1.7;
// (And planted at all, his hips no further from it than this.)
export const PLANT_MOST = 2.4;
// (Looked for so many times over, let so much further off each third.)
const PLANT_TRIES = 9;
const PLANT_MORE = 0.2;
// (Going no faster than this as it leaves his hands, ft/s, he has stopped with
// it.)
const STOPPED = 3;
// (Down on both with it, his hips so much further, feet, from the one than from
// the other before it leaves his hands: the other is his pivot foot.)
const EITHER = 0.3;
// Taking it in on the go (see HE GATHERS IT ON HIS STEPS): his first step with
// it no later than so much of a beat after he has it, his feet timed to that
// from so many beats before - no quicker a beat than so much of his own, nor
// slower.
export const GATHER_WAIT = 1;
const GATHER_AHEAD = 4;
const GATHER_QUICK = 0.72;
const GATHER_SLOW = 1.4;
// (And strides, the steps he has with it, whichever way he goes: a man with
// the ball in his hands and two steps to take doesn't spend them shuffling.)
export const gatherRate = (
	mode: Exclude<StepMode, "stand">,
	pace: number,
	cadence: StepIn["cadence"],
): number =>
	mode === "slide"
		? cadence(pace < RUN_FROM ? "walk" : "run", pace)
		: cadence(mode, pace);
// (A foot held up off the floor, his steps with it used, no longer than this
// past when it would come down, ms.)
const GATHER_HANG = 260;
// (A free foot no further than this from where it would step to stays
// where it is, feet.)
// (His weight goes over to them that much - see moves/footing.ts - sooner than
// he shuffles it out and in after him.)
const PIVOT_STAY = 0.4;

// INSIDE: the ball his, a foot on the line is out of bounds (Rule 8 II) - so
// along a line or in the corner he sets it down in from it, all of his shoe:
// so far behind his ankle, and in front of it (feet, for a man 6 ft 6 in),
// and half its width and a little more.
const SHOE_BACK = 0.24;
const SHOE_ON = 0.68;
const SHOE_IN = 0.42;
const insideOf = (at: Pt, yaw: number, scale: number): Pt => {
	const f = Math.cos(yaw) * scale;
	const s = Math.sin(yaw) * scale;
	const x0 = SHOE_IN - Math.min(-SHOE_BACK * f, SHOE_ON * f);
	const x1 = COURT_W - SHOE_IN - Math.max(-SHOE_BACK * f, SHOE_ON * f);
	const y0 = SHOE_IN - Math.min(-SHOE_BACK * s, SHOE_ON * s);
	const y1 = COURT_H - SHOE_IN - Math.max(-SHOE_BACK * s, SHOE_ON * s);
	return {
		x: Math.min(x1, Math.max(x0, at.x)),
		y: Math.min(y1, Math.max(y0, at.y)),
	};
};

// ROOM BESIDE THE NEXT MAN (see legRoom.ts). A step's leg is held against the
// legs of the men by him at so much of its swing, and of its time down (stood,
// he is on it for good: of so long, ms) - and each counted so much.
const ROOM_SWING = [0.15, 0.35, 0.55, 0.75] as const;
const ROOM_DOWN = [0, 0.25, 0.5, 0.75, 1] as const;
const ROOM_STOOD = 700;
const ROOM_COUNTS = [0.5, 0.5, 0.5, 0.5, 0.6, 0.6, 0.6, 0.6, 0.5] as const;
// (No more legs than these looked at at once: four men's.)
const ROOM_LEGS = 8;
// A foot this far (feet) off where it was going weighs as much as a leg this
// far in another.
const ROOM_OFF = 0.8;
const ROOM_IN = 0.12;
// (Nor any further off it than this, and with so much air between the two.)
const ROOM_MOST = 1;
const ROOM_SPARE = 0.24;
// (A foot stays on its own side of the other at least so far, feet - or as far
// as it was going to be.)
const ROOM_SIDE = 0.3;
// (And swinging through, no nearer it than this.)
const ROOM_PAST = 0.15;

// WHERE A FOOT HOLDS HIM BEST: put down as his hips are at the a'th of the
// points (xs, ys), and he stays over it through the b'th - as near `at` as
// that allows, no further out from under him as it comes down than he
// reaches - and how far his hips get from it (feet; sized for a man `scale`
// times 6 ft 6 in). Going up off it at the b'th (a jumper), it is under him
// then: put down toward there, as he steps into his shot.
export type Planted = { x: number; y: number; far: number; end: number };
// (Under him as he goes up: no further than this from his hips, feet - and
// put down to be nearer.)
const RISE_FREE = 1.5;
const RISE_EASY = 1;
// Whether he can stay on it so, his hips no further from it than `most`.
export const holdsOver = (
	p: Planted,
	most: number,
	rises: boolean,
	scale: number,
): boolean =>
	p.far <= most * scale &&
	!(rises && p.end > (RISE_FREE * scale * most) / PLANT_MOST);
export const plantOver = (
	xs: ArrayLike<number>,
	ys: ArrayLike<number>,
	a: number,
	b: number,
	at: Pt,
	rises: boolean,
	scale: number,
): Planted => {
	const reach = REACH_MOST * scale;
	let { x, y } = at;
	// (No further than he reaches as it comes down.)
	const within = () => {
		const d = Math.hypot(x - xs[a]!, y - ys[a]!);
		if (d > reach) {
			x = xs[a]! + ((x - xs[a]!) * reach) / d;
			y = ys[a]! + ((y - ys[a]!) * reach) / d;
		}
	};
	const toward = (i: number, most: number) => {
		const d = Math.hypot(xs[i]! - x, ys[i]! - y);
		if (d > most) {
			x += ((xs[i]! - x) * (d - most)) / d;
			y += ((ys[i]! - y) * (d - most)) / d;
			within();
		}
	};
	if (rises) {
		toward(b, RISE_EASY * scale);
	}
	// (In toward his hips where they get too far from it: under the way he goes
	// from there on, all of it - as near as he can have it, the nearest found.)
	let best: Planted | undefined;
	for (let n = 0; ; n++) {
		let far = 0;
		let f = a;
		for (let i = a; i <= b; i++) {
			const d = Math.hypot(xs[i]! - x, ys[i]! - y);
			if (d > far) {
				far = d;
				f = i;
			}
		}
		if (!best || far < best.far) {
			best = { x, y, far, end: Math.hypot(xs[b]! - x, ys[b]! - y) };
		}
		if (far <= PIVOT_EASY * scale || n === PLANT_TRIES || rises) {
			return best;
		}
		toward(f, (PIVOT_EASY + PLANT_MORE * Math.floor(n / 3)) * scale);
	}
};

// HE LOADS, AND GOES. A man about to burst off somewhere - from a stand, a
// slow walk, turned back on himself - doesn't lift a foot and step out: he
// sets one foot out behind him, away from where he is going, the other near
// under him, gets down over the two and falls that way, and drives off them,
// both still down as he starts to move, till each is a long way behind him -
// the one behind first, brought through to come down nearly under him, him
// already at a run. (34 NBA men on film, from under 3 feet a second to 10 and
// more: 1.5 ft behind his hips and .3 as he gets going, down some 330 and 230
// ms before; the first up 130 ms after, 2 ft behind him, the other 230 after,
// 1.7 behind; the first step down 400 after.)
//
// Off he goes as he passes GO_PACE (feet a second) the way he will be going
// GO_OVER ms on, pushed at least GO_PUSH (ft/s a second) over that - all of
// this from the second of those.
const GO_PACE = 2.5;
const GO_OVER = 250;
const GO_PUSH = [7, 12] as const;
// (Set for it this long before, at the soonest, ms - and only once he is
// going no quicker than LOAD_PACE.)
const LOAD_FROM = 560;
const LOAD_PACE = 3.5;
// (Where the one behind goes, how far behind where his hips are as he goes,
// feet - the other right under them. And how much which side he goes to
// says which is which, against where they are.)
const LOAD_BACK = 1.8;
const LOAD_APART = 2;
const LOAD_AHEAD = 1.1;
const LOAD_WIDE = 0.7;
const LOAD_SIDE = 2;
// (Stepped there, if it is so far off it - and down this long before, at
// least, ms.)
const LOAD_OFF = 0.6;
const LOAD_STEP = 230;
const LOAD_LEAST = 60;
// (The other down so long as it steps, ms.)
const LOAD_DOWN = 40;
// (And up again once he is this far past it, feet - or so long after he
// goes, ms, whichever is first.)
const LOAD_TRAIL = 2.2;
const LOAD_OVER = 1.1;
const LOAD_PUSH = 230;
// (Side on: how much of his way is out to one side of him.)
const LOAD_OPEN = 0.2;
type Going = {
	// When he goes, and which way (a unit).
	t: number;
	ux: number;
	uy: number;
	// How much of all this it takes (0 to 1).
	hard: number;
	// From when he sets himself for it.
	from: number;
	// How many steps he has taken for it.
	steps: number;
};

const wrap = (a: number) => a - 2 * Math.PI * Math.round(a / (2 * Math.PI));
const clamp01 = (x: number) => (x < 0 ? 0 : x > 1 ? 1 : x);

// How he steps going so fast (feet a second), so far round off the way he
// faces (radians, 0 to pi), down in his stance or not.
export const goingMode = (
	pace: number,
	off: number,
	stance: boolean,
): Exclude<StepMode, "stand"> => {
	if (
		(stance && pace < STANCE_RUN) ||
		(pace < SLIDE_UNDER && off > SLIDE_OFF[0] && off < SLIDE_OFF[1])
	) {
		return "slide";
	}
	// (Going back that way, quick or not, he backpedals: his feet point
	// the way he faces, as the rest of him does - not round the way he
	// goes, to be swung back round on their balls as each comes down.)
	if (off >= Math.PI * 0.72) {
		return "back";
	}
	return pace < RUN_FROM ? "walk" : "run";
};
// His steps a second sliding so fast (feet a second): each foot's out and
// close a step.
export const slidesPerSecond = (pace: number): number => {
	const n = SLIDE_RATE.length;
	if (pace <= SLIDE_RATE[0]![0]) {
		return SLIDE_RATE[0]![1];
	}
	for (let i = 1; i < n; i++) {
		const [v1, r1] = SLIDE_RATE[i]!;
		if (pace <= v1) {
			const [v0, r0] = SLIDE_RATE[i - 1]!;
			return r0 + ((r1 - r0) * (pace - v0)) / (v1 - v0);
		}
	}
	return SLIDE_RATE[n - 1]![1];
};

// A stretch's steps, planned as far on as they are wanted - a long stretch
// a little at a time, not all of it the first time it is looked at.
export type FootPlanner = {
	// His steps so far (in the order they were planned), and each foot's:
	// right, left.
	steps: FootStep[];
	feet: [FootStep[], FootStep[]];
	// Plans on till his steps through t are settled.
	// (`past` it that far: see SETTLED.)
	through: (t: number, past?: number) => void;
	// Whether every step to the end of it is planned (and none will change).
	done: () => boolean;
};
// (Planned on this far past where it is wanted, ms: no later step changes
// one this far back. Kept that far ahead as it is wanted - a step or so at a
// time, as the game plays - rather than a whole stretch of it at once each
// time it runs out: a frame here and there that took that much longer to
// draw.)
const SETTLED = 2500;

// Every step of a whole stretch.
export const footsteps = (x: StepIn): FootStep[] => {
	const plan = footPlanner(x);
	plan.through(x.to);
	return plan.steps;
};

export const footPlanner = (x: StepIn): FootPlanner => {
	const scale = x.height / 6.5;
	const h = HIPS * x.height;
	const { from, to } = x;
	// The path on the grid: where, how fast, how hard that is changing (each
	// point read the first time it is wanted).
	const n = Math.max(2, Math.ceil((to - from) / GRID) + 1);
	const T = (i: number) => Math.min(to, from + i * GRID);
	// (Each point's spot, read the first time it is wanted and kept as
	// numbers - x.at's answer read there and then, not kept.)
	const Px = new Float64Array(n);
	const Py = new Float64Array(n);
	const Pk = new Uint8Array(n);
	const pointAt = (i: number): void => {
		if (Pk[i] === 0) {
			const q = x.at(T(i));
			Px[i] = q.x;
			Py[i] = q.y;
			Pk[i] = 1;
		}
	};
	const idx = (t: number) =>
		Math.max(0, Math.min(n - 1, Math.round((t - from) / GRID)));
	// (The way he faces and whether he is down in his stance, read on the
	// same grid - each the first time it is wanted.)
	const Y: number[] = [];
	const S: boolean[] = [];
	const yawAt = (t: number) => {
		const i = idx(t);
		return (Y[i] ??= x.yaw(T(i)));
	};
	const stanceAt = (t: number) => {
		const i = idx(t);
		return (S[i] ??= x.stance(T(i)));
	};
	const W: number[] = [];
	const wideAt = (t: number) => {
		if (!x.wide) {
			return 1;
		}
		const i = idx(t);
		return (W[i] ??= x.wide(T(i)));
	};
	const B: number[] = [];
	const baseAt = (t: number) => {
		if (!x.base) {
			return 0;
		}
		const i = idx(t);
		return (B[i] ??= clamp01(x.base(T(i))));
	};
	// (That much wider than `spread`, on a handler's base.)
	const based = (t: number, mode: StepMode, spread: number) => {
		const wide = BASE_SPREAD[mode];
		if (wide === undefined || wide <= spread) {
			return spread;
		}
		const b = baseAt(t);
		return b > 0 ? spread + (wide - spread) * b : spread;
	};
	// (And where his move has his feet - null for none.)
	const O: ([Pt, Pt] | null)[] = [];
	const ownAt = (t: number): [Pt, Pt] | undefined => {
		if (!x.own) {
			return undefined;
		}
		const i = idx(t);
		let o = O[i];
		if (o === undefined) {
			o = x.own(T(i)) ?? null;
			O[i] = o;
		}
		return o ?? undefined;
	};
	const span = (k: number) => Math.max(1, Math.round(k / GRID));
	// (Each point's velocity, and how fast that is, worked out the first
	// time it is wanted - asked again and again of the same points, whether
	// he is stood, a stride's beat at his pace - and kept as numbers, written
	// to velX and velY: nothing made for it.)
	const Vx = new Float64Array(n);
	const Vy = new Float64Array(n);
	const Vk = new Uint8Array(n);
	const Sp: number[] = [];
	let velX = 0;
	let velY = 0;
	const velTo = (i: number): void => {
		if (Vk[i] === 0) {
			const k = span(V_OVER);
			const a = Math.max(0, i - k);
			const b = Math.min(n - 1, i + k);
			const dt = (T(b) - T(a)) / 1000;
			if (dt <= 0) {
				Vx[i] = 0;
				Vy[i] = 0;
			} else {
				pointAt(a);
				pointAt(b);
				Vx[i] = (Px[b]! - Px[a]!) / dt;
				Vy[i] = (Py[b]! - Py[a]!) / dt;
			}
			Vk[i] = 1;
		}
		velX = Vx[i]!;
		velY = Vy[i]!;
	};
	const velAtTo = (t: number): void => velTo(idx(t));
	// A velocity measured across a clipped window belongs at its center.
	// Use those actual times for acceleration near takeoff and landing.
	const accelerations: Pt[] = [];
	const centerOf = (j: number, v: number) =>
		(T(Math.max(0, j - v)) + T(Math.min(n - 1, j + v))) / 2;
	const acceleration = (i: number): Pt => {
		const cached = accelerations[i];
		if (cached) {
			return cached;
		}
		const k = span(A_OVER);
		const a = Math.max(0, i - k);
		const b = Math.min(n - 1, i + k);
		const v = span(V_OVER);
		const dt = (centerOf(b, v) - centerOf(a, v)) / 1000;
		velTo(a);
		const fx = velX;
		const fy = velY;
		velTo(b);
		const load =
			dt > 0 ? { x: (velX - fx) / dt, y: (velY - fy) / dt } : { x: 0, y: 0 };
		accelerations[i] = load;
		return load;
	};
	// (Where he is at t, written to posX and posY - nothing made for it:
	// asked over and over along a stretch, see outrun.)
	let posX = 0;
	let posY = 0;
	const posTo = (t: number): void => {
		const at = Math.max(from, Math.min(to, t));
		const i = Math.min(n - 2, Math.floor((at - from) / GRID));
		const dt = T(i + 1) - T(i);
		const w = dt > 0 ? (at - T(i)) / dt : 0;
		pointAt(i);
		pointAt(i + 1);
		posX = Px[i]! + (Px[i + 1]! - Px[i]!) * w;
		posY = Py[i]! + (Py[i + 1]! - Py[i]!) * w;
	};
	const posAt = (t: number): Pt => {
		posTo(t);
		return { x: posX, y: posY };
	};
	const paceAt = (t: number) => {
		const i = idx(t);
		let p = Sp[i];
		if (p === undefined) {
			velTo(i);
			p = Math.hypot(velX, velY);
			Sp[i] = p;
		}
		return p;
	};
	// How fast he gets anywhere: from GETS_OVER before to as long after.
	const getsAt = (t: number) => {
		const a = Math.max(from, t - GETS_OVER);
		const b = Math.min(to, t + GETS_OVER);
		if (b <= a) {
			return 0;
		}
		posTo(a);
		const x0 = posX;
		const y0 = posY;
		posTo(b);
		return (Math.hypot(posX - x0, posY - y0) * 1000) / (b - a);
	};
	// Stood over the next moment.
	const stoodAt = (t: number) => {
		for (let s = t; s <= Math.min(to, t + STOOD_LOOK); s += GRID * 2) {
			if (paceAt(s) >= STOOD) {
				return false;
			}
		}
		return true;
	};
	// How he steps at t: the way he goes against the way he faces.
	const modeAt = (t: number): StepMode => {
		if (stoodAt(t)) {
			return "stand";
		}
		velAtTo(t);
		const vx = velX;
		const vy = velY;
		return goingMode(
			Math.hypot(vx, vy),
			Math.abs(wrap(Math.atan2(vy, vx) - yawAt(t))),
			stanceAt(t),
		);
	};
	// The way his legs go at t, stepping so (see POINT_WITH).
	const wayAt = (t: number, mode: StepMode): number => {
		const face = yawAt(t);
		if (mode !== "walk" && mode !== "run") {
			return face;
		}
		velAtTo(t);
		const vx = velX;
		const vy = velY;
		const d = wrap(Math.atan2(vy, vx) - face);
		// (Walking, not round after a way further off his facing than his
		// side - going back that way, he steps back on feet that point the
		// way he faces, not twisted round toward where he goes: a step
		// planned walking on that comes down after he has turned to back
		// off. Running, his feet go where he goes, whatever.)
		const k =
			clamp01((Math.hypot(vx, vy) - POINT_FROM) / (POINT_WITH - POINT_FROM)) *
			(mode === "walk"
				? clamp01((POINT_OFF_MOST - Math.abs(d)) / POINT_OFF_EASE)
				: 1);
		return k > 0
			? face + Math.max(-LEGS_OFF_FACE, Math.min(LEGS_OFF_FACE, d * k))
			: face;
	};
	// Out to his right (a unit), going that way at t: square to the way his
	// legs go.
	const rightAt = (t: number, mode: StepMode): Pt => {
		const dir = wayAt(t, mode);
		// (The floor's y runs toward the camera: his left is (sin, -cos) - see
		// bodyPoint in evaluate.ts.)
		return { x: -Math.sin(dir), y: Math.cos(dir) };
	};
	const Gd: number[] = [];
	const guardsAt = (t: number) => {
		if (!x.guards) {
			return 0;
		}
		const i = idx(t);
		return (Gd[i] ??= x.guards(T(i)));
	};
	const Bl: number[] = [];
	const onBallAt = (t: number) => {
		if (!x.onBall) {
			return 0;
		}
		const i = idx(t);
		return (Bl[i] ??= x.onBall(T(i)));
	};
	const spreadOf = (t: number, mode: StepMode) => {
		let spread =
			mode === "run" ? alongPace(SPREAD_RUN, paceAt(t)) : SPREAD[mode];
		const stood = () =>
			SPREAD.stand + (GUARD_SPREAD - SPREAD.stand) * guardsAt(t);
		if (stanceAt(t)) {
			spread = Math.max(spread, STANCE_SPREAD, stood()) * wideAt(t);
		} else if (mode === "stand") {
			spread = stood() * wideAt(t);
		} else if (mode === "walk") {
			const slow = clamp01(
				(WALK_CLOSE[1] - getsAt(t)) / (WALK_CLOSE[1] - WALK_CLOSE[0]),
			);
			if (slow > 0) {
				spread += (stood() * wideAt(t) - spread) * slow;
			}
			spread += (STROLL_SPREAD - spread) * (x.stroll?.(t) ?? 0);
		}
		const wide = BALL_SPREAD[mode];
		if (wide !== undefined) {
			const on = onBallAt(t);
			if (on > 0) {
				// (Hardly going, as wide as he stands.)
				const slow =
					mode === "stand"
						? 1
						: clamp01((BALL_CLOSE - paceAt(t)) / (BALL_CLOSE - STOOD));
				const to = wide + (BALL_SPREAD.stand! - wide) * slow;
				spread += Math.max(0, to * wideAt(t) - spread) * on;
			}
		}
		if (mode === "slide" || mode === "back") {
			spread *= 1 - BACK_IN * backing(t);
		}
		return based(t, mode, spread) * scale;
	};
	// (How much he is giving ground straight back, quick: see BACK_IN.)
	const backing = (t: number): number => {
		velAtTo(t);
		const v = Math.hypot(velX, velY);
		const face = yawAt(t);
		const back =
			v > 0 ? -(velX * Math.cos(face) + velY * Math.sin(face)) / v : 0;
		return back > 0
			? back *
					back *
					clamp01((v - BACK_IN_PACE[0]) / (BACK_IN_PACE[1] - BACK_IN_PACE[0]))
			: 0;
	};
	const toeAt = (t: number, mode: StepMode, foot: 0 | 1) => {
		const dir = wayAt(t, mode);
		const out =
			stanceAt(t) || mode === "slide"
				? TOE_OUT_STANCE
				: mode === "walk"
					? TOE_OUT + (STROLL_TOE_OUT - TOE_OUT) * (x.stroll?.(t) ?? 0)
					: TOE_OUT;
		// (Turned out: the right foot round to his right - a yaw turned on,
		// as the floor's y runs toward the camera.)
		return wrap(dir + (foot === 0 ? out : -out));
	};
	// Its toes as it comes down at t: kept within LAND_OUT_MOST/LAND_IN_MOST
	// of the way he faces then.
	const landYaw = (yaw: number, t: number, foot: 0 | 1) => {
		const face = yawAt(t);
		const side = foot === 0 ? 1 : -1;
		const off = wrap(yaw - face) * side;
		const kept = Math.max(-LAND_IN_MOST, Math.min(LAND_OUT_MOST, off));
		return kept === off ? yaw : wrap(face + kept * side);
	};
	// (Turned in toward the other no further than PAIR_IN_MOST.)
	const pairYaw = (foot: 0 | 1, yaw: number, other: FootStep) => {
		const side = foot === 0 ? -1 : 1;
		return wrap(yaw - other.yaw) * side > PAIR_IN_MOST
			? wrap(other.yaw + PAIR_IN_MOST * side)
			: yaw;
	};
	// (How much further out he sets a foot, pushed so hard.)
	const pushedHard = (push: number, by: readonly [number, number] = PUSHED) =>
		clamp01((push - by[0]) / (by[1] - by[0]));
	// (How much further out he sets a foot than he stands, pulled up at `t`,
	// his stance `stood` out to a side.)
	const bracedAt = (t: number, stood: number): number => {
		const before = Math.max(from, t - BRACED_OVER);
		const s = Math.max(GRID, t - before) / 1000;
		return Math.max(
			0,
			Math.min(
				BRACED_MOST - stood,
				BRAKED_SPREAD * pushedHard((paceAt(before) - paceAt(t)) / s),
			),
		);
	};
	// (When he stops going the way he goes at `t`, haltX, haltY, pulling up hard
	// for it - with nothing else to set his feet for.)
	let haltX = 0;
	let haltY = 0;
	const haltAt = (t: number): number | undefined => {
		const v = paceAt(t);
		if (
			v < STOOD ||
			v > TWO_PACE ||
			heldAt(t) >= 0 ||
			(held.length > 0 && gathering(t)) ||
			setAtOf(t) !== undefined ||
			ownAt(t)
		) {
			return undefined;
		}
		velAtTo(t);
		haltX = velX / v;
		haltY = velY / v;
		for (let s = t + GRID; s <= Math.min(to, t + TWO_LOOK); s += GRID) {
			velAtTo(s);
			if (velX * haltX + velY * haltY < STOOD * 0.6) {
				return (v * 1000) / (s - t) >= TWO_HARD && heldAt(s) < 0
					? s
					: undefined;
			}
		}
		return undefined;
	};
	// (And how much of how wide he set them pulling up he still has.)
	const bracedLately = (t: number, stood: number): number => {
		let most = 0;
		for (let ago = 0; ago < BRACED_FOR; ago += BRACED_OVER / 2) {
			if (t - ago > from) {
				most = Math.max(
					most,
					bracedAt(t - ago, stood) * (1 - ago / BRACED_FOR),
				);
			}
		}
		return most;
	};
	// (How far ahead of his hips a foot of his comes to rest, off the way
	// ux, uy he pulls up from.)
	const restAhead = (foot: 0 | 1, r: Pt, ux: number, uy: number): number =>
		(REST_AHEAD + REST_APART * (foot === 0 ? 1 : -1) * (r.x * ux + r.y * uy)) *
		scale;
	// (How hard he has pulled up by `t`: 0, not to speak of; 1, all of it.)
	const brakedAt = (t: number): number => {
		const before = Math.max(from, t - BRACED_OVER);
		const s = Math.max(GRID, t - before) / 1000;
		return pushedHard((paceAt(before) - paceAt(t)) / s);
	};
	// (How far off its place across him this step of his lands: see STRAYS.)
	let stray = 0;
	// (And how much longer than his usual it takes him, ms: see UNEVEN_OF.)
	let late = 0;
	// Where a foot comes down for a time down over [t0, t1]: under him
	// halfway through it, out to its side, and leaned off how hard his going
	// changes over it.
	const spotFor = (foot: 0 | 1, t0: number, t1: number, mode: StepMode): Pt => {
		const mid =
			t0 +
			(t1 - t0) * (mode === "run" ? UNDER_RUN : mode === "walk" ? UNDER : 0.5);
		const c = posAt(
			mode === "walk" || mode === "run" ? mid - late * UNEVEN_UNDER : mid,
		);
		const { x: ax, y: ay } = supportLoad(t0, t1, from, to, GRID, acceleration);
		let lx = (-h / G) * ax * LEAN_SHARE;
		let ly = (-h / G) * ay * LEAN_SHARE;
		const strides = mode === "walk" || mode === "run" ? mode : undefined;
		if (strides) {
			velAtTo(mid);
			const v = Math.hypot(velX, velY);
			if (v > 0.1) {
				const ux = velX / v;
				const uy = velY / v;
				const on = ax * ux + ay * uy;
				const by = ax * uy - ay * ux;
				const along = (-h / G) * on * (on < 0 ? LEAN_BRAKE : LEAN_GO);
				const across = (-h / G) * by * LEAN_TURN;
				lx = ux * along + uy * across;
				ly = uy * along - ux * across;
			}
		}
		// (Pulling up on the move, out in front of him: see SLIDE_BRAKE.)
		let most = LEAN_MOST * scale;
		let braking = 0;
		if (mode === "slide") {
			velAtTo(mid);
			const v = Math.hypot(velX, velY);
			const on = v > 0.1 ? (ax * velX + ay * velY) / v : 0;
			if (on < 0) {
				const more = (-h / G) * (SLIDE_BRAKE - LEAN_SHARE) * on;
				lx += (velX / v) * more;
				ly += (velY / v) * more;
				braking = pushedHard(-on);
				most += (SLIDE_MOST - LEAN_MOST) * scale * braking;
			}
		}
		const leant = x.leant ? 1 - LEANT * x.leant(mid) : 1;
		lx *= leant;
		ly *= leant;
		const l = Math.hypot(lx, ly);
		if (l > most) {
			lx *= most / l;
			ly *= most / l;
		}
		const r = rightAt(mid, mode);
		if (mode === "slide") {
			velAtTo(mid);
			const v = Math.hypot(velX, velY);
			const back = SLIDE_BEHIND * scale * clamp01(v / STOOD);
			lx -= (velX / Math.max(v, 1e-6)) * back;
			ly -= (velY / Math.max(v, 1e-6)) * back;
		}
		let spread =
			spreadOf(mid, mode) +
			(strides
				? PUSHED_SPREAD[strides] *
					pushedHard(
						Math.hypot(ax, ay),
						strides === "run" ? PUSHED_RUN : PUSHED,
					) *
					scale
				: 0);
		if (mode === "stand") {
			spread += bracedLately(t0, spread / scale) * scale;
		}
		const w = spread * (foot === 0 ? 1 : -1);
		// (His lean out to the side carries the foot on the inside of it in
		// toward the other only so far - walking or sliding, no nearer the line
		// he goes along than SIDE_KEEP of how far out it goes: not across under
		// him to the far side of his hips, leaning into a tight corner, his legs
		// crossed. Running, LEAN_INSIDE of it, over the line if that is where it
		// comes down.)
		const lean = lx * r.x + ly * r.y;
		const lat = mode === "run" && lean * w < 0 ? lean * LEAN_INSIDE : lean;
		const keep = SIDE_KEEP * spread - SLIDE_MOST * scale * braking;
		const want =
			mode === "run"
				? w + lat
				: foot === 0
					? Math.max(w + lat, keep)
					: Math.min(w + lat, -keep);
		const off = strides
			? stray *
				(strides === "run" ? alongPace(STRAYS_RUN, paceAt(mid)) : STRAYS_WALK) *
				scale
			: 0;
		const by = want - w - lean + (foot === 0 ? off : -off);
		const at = {
			x: c.x + lx + r.x * (w + by),
			y: c.y + ly + r.y * (w + by),
		};
		if (mode === "walk") {
			velAtTo(mid);
			const v = Math.hypot(velX, velY);
			const even =
				EVENED *
				clamp01((v - EVENED_PACE[0]) / (EVENED_PACE[1] - EVENED_PACE[0]));
			if (even > 0) {
				const on = (w * even * (r.x * velX + r.y * velY)) / (v * v);
				at.x -= velX * on;
				at.y -= velY * on;
			}
		}
		if (x.ahead && (mode === "slide" || mode === "back")) {
			// (Across or back, one of them up ahead of the other: see
			// StepIn.ahead - none of it that puts a foot further out than
			// AHEAD_REACH.)
			const up = (x.ahead(mid) / 2) * scale * (foot === 0 ? 1 : -1);
			posTo(t0);
			const ox = at.x - posX;
			const oy = at.y - posY;
			// (How far on along that way it is already, and how far off it.)
			const on = (ox * r.y - oy * r.x) * Math.sign(up);
			const off = ox * r.x + oy * r.y;
			const reach = AHEAD_REACH * scale;
			const room = Math.sqrt(Math.max(0, reach * reach - off * off)) - on;
			const go = Math.sign(up) * Math.max(0, Math.min(Math.abs(up), room));
			at.x += r.y * go;
			at.y -= r.x * go;
		}
		return within(at, t0);
	};
	// (No further out from under him as it comes down, at t0, than he
	// reaches.)
	const within = (at: Pt, t0: number, reach = REACH_MOST * scale): Pt => {
		posTo(t0);
		const c0x = posX;
		const c0y = posY;
		const d = Math.hypot(at.x - c0x, at.y - c0y);
		return d <= reach
			? at
			: {
					x: c0x + ((at.x - c0x) * reach) / d,
					y: c0y + ((at.y - c0y) * reach) / d,
				};
	};
	const steps: FootStep[] = [];
	const feet: [FootStep[], FootStep[]] = [[], []];
	// HIS PIVOT FOOT (see PIVOT_STRIDE): each time the ball is in his hands,
	// and whether he went off it after all. Set on it when the rule has him
	// set - stood with it - or once his gather steps are down, whichever is
	// first: each step that comes down after he has it is counted, and the
	// one that uses up his gather sets him (not stepped on and on while his
	// hips come to rest, the steps counted by his hips' pace a step or two
	// short of what his feet were drawn doing).
	const held = x.held ?? [];
	const broke = held.map(() => false);
	const setAt = held.map((h) =>
		h.length === 5 && h[3] <= 0 ? Math.min(h[0], h[2]) : h[0],
	);
	const lands = held.map(() => 0);
	// (His pivot foot, once his steps have made it that one - see HE GATHERS
	// IT ON HIS STEPS.)
	const pivots: (FootStep | undefined)[] = held.map(() => undefined);
	// (And whether he is off again on them, not stopping - once that is settled.)
	const goes = held.map(() => false);
	const decided = held.map(() => false);
	const had = held.map(() => false);
	const heldAt = (t: number): number => {
		for (let k = 0; k < held.length; k++) {
			// (Caught not going anywhere, on both: set from then, whichever he
			// lifts first.)
			const h = held[k]!;
			if (h.length === 5 && h[3] < GATHER_LANDS && !had[k] && t > h[2]) {
				had[k] = true;
				if (last[0] >= 0 && last[1] >= 0) {
					const on = (f: 0 | 1) => {
						const s = downOver(f, h[2], h[2]);
						return s !== undefined && s.t0 <= h[2];
					};
					if (on(0) && on(1)) {
						setAt[k] = Math.min(setAt[k]!, h[2]);
					}
				}
			}
			if (t >= setAt[k]! && t < held[k]![1]) {
				return k;
			}
		}
		return -1;
	};
	// Each foot's last time down (its step in `steps`).
	const last: [number, number] = [-1, -1];
	// The first of his steps with it (see HE GATHERS IT ON HIS STEPS), however he
	// came to take it: put down where he can stay over it till the ball leaves
	// his hands, his pivot foot - or beside the other still down, if that is the
	// one he can stay over. Whose hold it is of, and which foot. (None, off again
	// on them.)
	const plants = (s: FootStep): [number, FootStep] | undefined => {
		for (let k = 0; k < held.length; k++) {
			const h = held[k]!;
			if (
				h.length !== 5 ||
				h[3] < 1 ||
				lands[k]! > 0 ||
				goes[k] ||
				pivots[k] ||
				s.t0 <= h[2] ||
				s.t0 >= Math.min(setAt[k]!, goneBy(k)) ||
				(x.set && s.t0 === from) ||
				// (Lifted since he has it, not going anywhere: he had it on both.)
				(h[3] < GATHER_LANDS && (steps[last[s.foot]]?.t1 ?? 0) > h[2])
			) {
				continue;
			}
			if (!decided[k] && h[3] >= GATHER_LANDS) {
				const mode = modeAt(s.t0);
				if (
					mode !== "stand" &&
					!stopsWith(k) &&
					goesFrom(k, s.t0, beatOf(mode, paceAt(s.t0), s.t0).beat)
				) {
					goes[k] = true;
					setAt[k] = h[1];
					continue;
				}
			}
			const rises = risesWith(k);
			const p = plantAt(s, s.t0, goneBy(k), rises);
			const o = steps[last[s.foot === 0 ? 1 : 0]];
			if (!rises && p.far > PIVOT_EASY * scale && o && o.t1 > s.t0) {
				const far = farFrom(o, s.t0, goneBy(k));
				if (far < p.far && far <= PLANT_MOST * scale) {
					return [k, o];
				}
			}
			if (holdsOver(p, PLANT_MOST, rises, scale)) {
				s.x = p.x;
				s.y = p.y;
				return [k, s];
			}
		}
		return undefined;
	};
	const put = (s: FootStep) => {
		const on = plants(s);
		if (on) {
			on[1].t1 = Infinity;
			pivots[on[0]] = on[1];
			setAt[on[0]] = s.t0;
		}
		if (x.inside?.some(([a, b]) => s.t0 < b && s.t1 > a)) {
			posTo(s.t0);
			// (Out of bounds with it: he throws it in.)
			if (posX > 0 && posX < COURT_W && posY > 0 && posY < COURT_H) {
				const at = insideOf(s, s.yaw, scale);
				s.x = at.x;
				s.y = at.y;
			}
		}
		steps.push(s);
		feet[s.foot].push(s);
		last[s.foot] = steps.length - 1;
		for (let k = 0; k < held.length; k++) {
			const h = held[k]!;
			if (h.length !== 5 || s.t0 <= h[2] || s.t0 >= h[1]) {
				continue;
			}
			// (Not going anywhere with it, a foot lifted since he has it: he had
			// it on both - set from then.)
			const was = feet[s.foot].at(-2);
			if (h[3] < GATHER_LANDS && was && was.t0 <= h[2] && was.t1 > h[2]) {
				setAt[k] = Math.min(setAt[k]!, h[2]);
				continue;
			}
			if (s.t0 < setAt[k]!) {
				// (Down on both out of the air: the one step.)
				if (x.set && s.t0 === from && s.foot === 1) {
					continue;
				}
				lands[k] = lands[k]! + 1;
				if (lands[k]! >= h[3]) {
					setAt[k] = s.t0;
					// (The second of his two steps: the foot he took the first on is
					// his pivot foot - or, that one come down again beside the other
					// still down, the other.)
					const o = steps[last[s.foot === 0 ? 1 : 0]];
					if (
						lands[k]! >= GATHER_LANDS &&
						o &&
						(goes[k] ? o.t1 === Infinity : o.t1 > s.t0)
					) {
						pivots[k] = o;
					}
				}
			}
		}
	};
	// (A foot's time down over t - or the first after it, by u.)
	const downOver = (f: 0 | 1, t: number, u: number): FootStep | undefined => {
		const fs = feet[f];
		let next: FootStep | undefined;
		for (let i = fs.length - 1; i >= 0; i--) {
			const s = fs[i]!;
			if (s.t0 <= t) {
				return s.t1 > t ? s : next;
			}
			if (s.t0 <= u) {
				next = s;
			}
		}
		return next;
	};
	// How far his hips get from it between t and u.
	const farFrom = (s: Pt, t: number, u: number): number => {
		let far = 0;
		for (; t <= Math.min(to, u); t += 2 * GRID) {
			posTo(t);
			far = Math.max(far, Math.hypot(posX - s.x, posY - s.y));
		}
		return far;
	};
	// Down on both with it, his to pivot on either: the one he can stay on till
	// the ball leaves his hands, if his way takes him off the other.
	const eithers: (FootStep | undefined)[] = held.map(() => undefined);
	const weighed = held.map(() => false);
	const eitherOf = (
		k: number,
		R: FootStep,
		L: FootStep,
	): FootStep | undefined => {
		if (!weighed[k]) {
			weighed[k] = true;
			const r = farFrom(R, setAt[k]!, held[k]![1]);
			const l = farFrom(L, setAt[k]!, held[k]![1]);
			const far = Math.max(r, l);
			if (far > PIVOT_EASY * scale && Math.abs(r - l) > EITHER * scale) {
				eithers[k] = r < l ? R : L;
			}
		}
		return eithers[k];
	};
	// His pivot foot's time down at t - none, the ball not in his hands
	// then, or no foot of his set on yet.
	const pivotAt = (t: number): FootStep | undefined => {
		const k = heldAt(t);
		if (k < 0 || broke[k]) {
			return undefined;
		}
		if (pivots[k] || goes[k]) {
			return pivots[k];
		}
		const h0 = setAt[k]!;
		const R0 = downOver(0, h0, t);
		const L0 = downOver(1, h0, t);
		const rDown = R0 !== undefined && R0.t0 <= h0;
		const lDown = L0 !== undefined && L0.t0 <= h0;
		if (rDown && lDown) {
			// On both as he is set: the other from the first he lifts.
			const rUp = R0.t1 <= t;
			const lUp = L0.t1 <= t;
			if (!rUp && !lUp) {
				return eitherOf(k, R0, L0);
			}
			return rUp && (!lUp || R0.t1 <= L0.t1) ? L0 : R0;
		}
		// On one: that one. On neither, the first down. (Caught on one, the other
		// on its way down: that is the first of his steps, and down on both he is
		// on it with, his to pivot on either.)
		if (rDown || lDown) {
			const D = (rDown ? R0 : L0)!;
			const N = rDown ? L0 : R0;
			const h = held[k]!;
			return h.length === 5 && lands[k] === 0 && N && D.t1 >= N.t0 && N.t0 <= t
				? (eitherOf(k, R0!, L0!) ??
						(D.t1 <= t || N.t1 <= t ? (D.t1 <= N.t1 ? N : D) : undefined))
				: D;
		}
		if (R0 && L0) {
			return R0.t0 <= L0.t0 ? R0 : L0;
		}
		return R0 ?? L0;
	};
	// Whether a foot is his pivot foot at t, and stays put: his hips still
	// over it (or the ball now gone on with him past it after all).
	const pinned = (f: 0 | 1, t: number): boolean => {
		const p = pivotAt(t);
		if (!p || p.foot !== f) {
			return false;
		}
		posTo(t);
		if (Math.hypot(posX - p.x, posY - p.y) > PIVOT_FREE * scale) {
			broke[heldAt(t)] = true;
			return false;
		}
		// (Down till it leaves his hands, if it was coming up before.)
		if (steps[last[f]] === p) {
			p.t1 = Infinity;
		}
		return true;
	};
	// (Down on both out of a hop with it, his steps used: neither his to lift till
	// it leaves his hands - his hips over the two of them still.)
	const hopped = (t: number): boolean => {
		const h = held[heldAt(t)];
		if (h?.length !== 5 || h[3] >= 0) {
			return false;
		}
		posTo(t);
		return [0, 1].every((f) => {
			const s = steps[last[f as 0 | 1]]!;
			return (
				s.t1 === Infinity &&
				Math.hypot(posX - s.x, posY - s.y) <= PIVOT_FREE * scale
			);
		});
	};
	// (The other foot, if this one is pinned at t.)
	const freeOf = (f: 0 | 1, t: number): 0 | 1 =>
		pinned(f, t) ? (f === 0 ? 1 : 0) : f;
	// No further out from his pivot foot than a stride, if the other is
	// pinned at t.
	const offPivot = (foot: 0 | 1, at: Pt, t: number): Pt => {
		const o = foot === 0 ? 1 : 0;
		if (!pinned(o, t)) {
			return at;
		}
		const P = steps[last[o]]!;
		const d = Math.hypot(at.x - P.x, at.y - P.y);
		const most = PIVOT_STRIDE * scale;
		return d <= most
			? at
			: {
					x: P.x + ((at.x - P.x) * most) / d,
					y: P.y + ((at.y - P.y) * most) / d,
				};
	};
	// Sliding, how much a foot is the one he leads with (1: he goes straight to
	// its side; -1, away from it; 0, straight on or back).
	const leads = (foot: 0 | 1, t: number): number => {
		velAtTo(t);
		const v = Math.hypot(velX, velY);
		if (v < STOOD) {
			return 0;
		}
		const r = rightAt(t, "slide");
		return ((velX * r.x + velY * r.y) / v) * (foot === 0 ? 1 : -1);
	};
	// His beat going that way at that pace (ms a step), and how long a foot is
	// down for it (sliding, `out` the one he leads with: see DUTY_SLIDE).
	const beatOf = (
		mode: Exclude<StepMode, "stand">,
		pace: number,
		t: number,
		out = 0,
	) => {
		let rate = mode === "slide" ? slidesPerSecond(pace) : x.cadence(mode, pace);
		if (mode === "walk") {
			const easy = x.stroll?.(t) ?? 0;
			if (easy > 0) {
				rate += (x.cadence("stroll", pace) - rate) * easy;
			}
		}
		const beat = 1000 / Math.max(0.8, rate);
		return { beat, down: dutyOf(mode, pace, out) * 2 * beat };
	};
	// Sliding, how much of a stride goes by from the other foot down to this
	// one: see SLIDE_CLOSE - as much as he goes across, his feet even going
	// straight on or back.
	const slideShare = (foot: 0 | 1, t: number): number =>
		0.5 - (SLIDE_CLOSE - 0.5) * leads(foot, t);
	// HE GATHERS IT ON HIS STEPS. Going somewhere as he takes the ball in - a
	// pass caught on the run, his dribble picked up - he has two steps with
	// it, counted from when he has it, and the foot he takes the first on is
	// his pivot foot. So he times his feet to it, as a player does: his last
	// step before it down as it comes, not one down the moment after he has
	// it, a step spent on nothing. Either he is off again on them - thrown or
	// up off the floor before a third comes down, on his dribble before the
	// second - or he stops on them: the first planted where he can stay over
	// it till the ball leaves his hands, the other stepping round it.
	//
	// When the ball is his no longer to step with, in the k'th of them: it
	// leaves his hands, or he leaves the floor with it.
	const goneBy = (k: number): number =>
		x.up || x.off ? Math.min(held[k]![1], to) : held[k]![1];
	// Where a foot down from `t0` holds him best till then, as near `at` as
	// that allows - and how far his hips get from it (feet).
	const plantAt = (at: Pt, t0: number, t1: number, rises: boolean): Planted => {
		const a = Math.min(n - 1, Math.max(0, Math.ceil((t0 - from) / GRID)));
		const b = Math.max(a, idx(Math.min(to, t1)));
		for (let i = a; i <= b; i++) {
			pointAt(i);
		}
		return plantOver(Px, Py, a, b, at, rises, scale);
	};
	// (Whether he goes up off them with it: not one he dribbles off again.)
	const risesWith = (k: number): boolean => x.up === true && held[k]![1] >= to;
	// (How long the second of them takes him: a stride - see gatherRate.)
	const strideOf = (
		mode: Exclude<StepMode, "stand">,
		t: number,
		beat: number,
	): number => Math.max(beat, 1000 / gatherRate(mode, paceAt(t), x.cadence));
	// Whether, the first down at t0, he is off again on them (see HeldSpan).
	const goesFrom = (k: number, t0: number, beat: number): boolean =>
		jump
			? t0 + beat * GATHER_SLOW >= jump.by
			: t0 + held[k]![4]! * beat + GATHER_HANG / 2 >= goneBy(k);
	// (Come to a stop with it by the time it leaves his hands: not off again on
	// them, if he can stop on the first - stood, his feet come down under him
	// wherever he is in his stride.)
	const stopsWith = (k: number): boolean =>
		!jump && paceAt(goneBy(k) - 2 * GRID) < STOPPED;
	// Whether the first of them, down at t0, does for him: off again on them, or
	// stopped on them, planted there.
	const servesAt = (k: number, t0: number, beat: number): boolean =>
		(goesFrom(k, t0, beat) && !stopsWith(k)) ||
		holdsOver(
			plantAt(posAt(t0 + beat / 4), t0, goneBy(k), risesWith(k)),
			PLANT_MOST - 0.1,
			risesWith(k),
			scale,
		);
	// How long after he has it (ms) the first of them must come down, at the
	// soonest, for that - worked out the once, at his beat as he has it.
	const waits: (number | undefined)[] = held.map(() => undefined);
	const waitOf = (k: number, beat: number): number => {
		let w = waits[k];
		if (w !== undefined) {
			return w;
		}
		w = 0;
		const h = held[k]!;
		if (h.length === 5 && h[3] >= GATHER_LANDS) {
			const end = goneBy(k);
			const most = beat * GATHER_WAIT;
			const stops = stopsWith(k);
			w = most;
			let off: number | undefined;
			for (let u = GRID; u < most; u += GRID) {
				const t0 = h[2] + u;
				if (t0 >= end || servesAt(k, t0, beat)) {
					w = u;
					off = undefined;
					break;
				}
				if (stops && goesFrom(k, t0, beat)) {
					off ??= u;
				}
			}
			w = off ?? w;
			if (w <= GRID) {
				w = 0;
			}
		}
		waits[k] = w;
		return w;
	};
	// Whether he has it on the go, his steps with it still to come.
	const gathering = (at: number): boolean => {
		for (let k = 0; k < held.length; k++) {
			const h = held[k]!;
			if (h.length === 5 && h[3] >= GATHER_LANDS && !pivots[k]) {
				if (at >= h[2] - GRID && at < h[1]) {
					return true;
				}
			}
		}
		return false;
	};
	// His beat from the step he is on, so that none comes down in that wait:
	// the step that would, down by the time he has it instead, or not till
	// after it, whichever is nearer - each on the way there that much quicker
	// or slower.
	const beatInto = (at: number, beat: number): number => {
		for (let k = 0; k < held.length; k++) {
			const h = held[k]!;
			if (h.length !== 5 || lands[k]! > 0 || h[1] <= at) {
				continue;
			}
			if (h[2] - at > beat * GATHER_AHEAD) {
				break;
			}
			const wait = waitOf(k, beat);
			const m = Math.max(1, Math.floor((h[2] - at) / beat) + 1);
			const natural = at + m * beat;
			if (wait <= 0 || natural <= h[2] || natural >= h[2] + wait) {
				return beat;
			}
			const early = (h[2] - GRID / 2 - at) / m / beat;
			const late = (h[2] + wait - at) / m / beat;
			return (
				beat *
				(early >= GATHER_QUICK && 1 / early <= late
					? early
					: Math.min(late, GATHER_SLOW))
			);
		}
		return beat;
	};
	// How long before he goes up the last of his steps comes down (see UP OFF A
	// STEP), and the longest one can have been down as he does.
	// (Slowed to a walk by then, he is never off both feet between two steps.)
	const endPace = x.off && !x.up ? paceAt(to - 2 * GRID) : 0;
	const offPace = endPace >= OFF_FROM ? endPace : 0;
	const offDown = Math.min(
		OFF_DOWN[1],
		Math.max(OFF_DOWN[0], (OFF_OVER * scale * 1000) / Math.max(1, offPace)),
	);
	const offMost = Math.min(
		OFF_MOST,
		Math.max(offDown, (OFF_ON * scale * 1000) / Math.max(1, offPace)),
	);
	// His beat from the step he is on, so that one of his steps is that one.
	const beatOff = (at: number, beat: number): number => {
		const left = to - offDown - at;
		if (offPace === 0 || left <= 0 || left > beat * (OFF_STEPS + 0.5)) {
			return beat;
		}
		let m = Math.max(1, Math.ceil(left / beat - OFF_SPARE));
		// (No more of them than he has left with the ball in his hands: each
		// longer then, or what his own beat has.)
		for (let k = 0; k < held.length; k++) {
			const h = held[k]!;
			if (h.length === 5 && h[2] <= at && h[1] >= to - GRID && !pivots[k]) {
				m = Math.min(m, Math.max(1, GATHER_LANDS - lands[k]!));
			}
		}
		return beat * Math.min(OFF_LONG, Math.max(OFF_QUICK, left / m / beat));
	};
	// His base for a time he is run into (see SET TO BE RUN INTO), from no
	// sooner than `after` - if he is ever set for it.
	const bracedFor = (b: Brace, after: number): SetOn | undefined => {
		const yaw = yawAt(b.at);
		const rx = -Math.sin(yaw);
		const ry = Math.cos(yaw);
		for (const k of BRACE_IN) {
			const w = b.wide * k;
			// (How far he goes over it: across, and on.)
			const box = [Infinity, -Infinity, Infinity, -Infinity];
			const holds = (s: number): boolean => {
				if (Math.abs(wrap(yawAt(s) - yaw)) > BRACE_TURN) {
					return false;
				}
				posTo(s);
				const across = (posX * rx + posY * ry) / scale;
				const on = (posX * ry - posY * rx) / scale;
				const a0 = Math.min(box[0]!, across);
				const a1 = Math.max(box[1]!, across);
				const o0 = Math.min(box[2]!, on);
				const o1 = Math.max(box[3]!, on);
				const o = (o1 - o0) / 2;
				if (
					o > BRACE_ON ||
					Math.hypot(w + (a1 - a0) / 2, o) > (b.reach ?? BRACE_REACH)
				) {
					return false;
				}
				box[0] = a0;
				box[1] = a1;
				box[2] = o0;
				box[3] = o1;
				return true;
			};
			let t0 = b.at;
			let t1 = b.at;
			let back = holds(b.at);
			let on = back;
			while (back || on) {
				back &&=
					t0 - GRID >= Math.max(after, b.at - (b.about ?? BRACE_BEFORE)) &&
					holds(t0 - GRID);
				if (back) {
					t0 -= GRID;
				}
				on &&=
					t1 + GRID <= Math.min(to, b.at + (b.about ?? BRACE_AFTER)) &&
					holds(t1 + GRID);
				if (on) {
					t1 += GRID;
				}
			}
			if (t1 - t0 < (b.about ?? BRACE_LEAST)) {
				continue;
			}
			const a = ((box[0]! + box[1]!) / 2) * scale;
			const o = ((box[2]! + box[3]!) / 2) * scale;
			const c = { x: a * rx + o * ry, y: a * ry - o * rx };
			const out = w * scale;
			return {
				feet: [
					{ x: c.x + rx * out, y: c.y + ry * out },
					{ x: c.x - rx * out, y: c.y - ry * out },
				],
				yaw,
				by: t0,
				end: t1 - BRACE_DOWN,
				till: t1,
				reach: BRACE_REACH * scale,
			};
		}
		return undefined;
	};
	// When he is set on both feet, in order: to be run into (see SET TO BE RUN
	// INTO), and for his jump as it ends (see SET FOR HIS JUMP).
	const sets: SetOn[] = [];
	for (const b of x.braces ?? []) {
		const set =
			b.at > from && b.at < to
				? bracedFor(b, Math.max(from, sets.at(-1)?.till ?? from))
				: undefined;
		if (set) {
			sets.push(set);
		}
	}
	let jump: SetOn | undefined;
	if (x.up && x.dip !== undefined && x.dip < to) {
		const dip = Math.max(from, x.dip);
		// (Down on both from as he starts down, or later: as soon as his hips
		// are no further than SET_REACH from where they will be halfway on
		// to his leaving the floor - his feet under him there, so he comes
		// down onto them that far behind them and goes up off them that far
		// past them, however quick he is going.)
		const end = to - UP_SET;
		let low = (dip + to) / 2;
		let by = end;
		for (let s = dip; s < end; s += GRID) {
			posTo(s);
			const ax = posX;
			const ay = posY;
			posTo((s + to) / 2);
			if (Math.hypot(ax - posX, ay - posY) <= SET_REACH * scale) {
				by = s;
				low = (s + to) / 2;
				break;
			}
		}
		if (by === end) {
			low = (end + to) / 2;
		}
		// (Laid as he has them, and faces, going up off them, about his hips
		// halfway there: his feet stay where they are as he goes on up through
		// them, and leave the floor where his legs have them in the air. Still
		// coming round to it at the bottom of his dip, they are already set to
		// it.)
		const yaw = yawAt(to);
		const own = ownAt(end);
		const as = own ? end : low;
		const feetThen = own ?? [
			spotFor(0, low, low + 400, "stand"),
			spotFor(1, low, low + 400, "stand"),
		];
		const turn = wrap(yaw - yawAt(as));
		const c0 = posAt(as);
		const c = posAt(low);
		const cs = Math.cos(turn);
		const sn = Math.sin(turn);
		const feet = feetThen.map((p) => ({
			x: c.x + (p.x - c0.x) * cs - (p.y - c0.y) * sn,
			y: c.y + (p.x - c0.x) * sn + (p.y - c0.y) * cs,
		})) as [Pt, Pt];
		jump = { feet, yaw, by, end, till: to, reach: REACH_MOST * scale };
		// (Never still planted for something else as he goes into it.)
		while (sets.length > 0 && sets.at(-1)!.till > by - SET_LOOK / 2) {
			sets.pop();
		}
		sets.push(jump);
	}
	// The one he is on, or about to be (within SET_LOOK), at t.
	const setAtOf = (t: number): SetOn | undefined => {
		for (const set of sets) {
			if (t < set.till) {
				return t + SET_LOOK >= set.by ? set : undefined;
			}
		}
		return undefined;
	};
	// (The way a foot set so points: as he is turned on it.)
	const setToe = (set: SetOn, foot: 0 | 1) =>
		wrap(set.yaw + (foot === 0 ? TOE_OUT : -TOE_OUT));
	// Which foot steps next, and when the last came down.
	let next: 0 | 1 = 0;
	let t = from;
	let landed = from;
	const going = x.feet || x.set ? "stand" : modeAt(from);
	if (going === "stand") {
		// Set as it starts.
		for (const foot of [0, 1] as const) {
			const at =
				x.feet?.[foot] ??
				ownAt(from)?.[foot] ??
				spotFor(foot, from, from, "stand");
			const off = x.feet ? undefined : x.lands?.[foot];
			put({
				foot,
				t0: from,
				t1: Infinity,
				x: at.x + (off?.x ?? 0),
				y: at.y + (off?.y ?? 0),
				yaw: toeAt(from, "stand", foot),
			});
		}
		// Down on both with the ball, the first of his two steps with it - and
		// off again on the other, as he may be off any he gathers it on (see HE
		// GATHERS IT ON HIS STEPS): not stopped on a pivot foot he is gone from
		// before it leaves his hands.
		const on = x.set ? modeAt(from) : "stand";
		if (on !== "stand") {
			const { beat } = beatOf(on, paceAt(from), from);
			for (let k = 0; k < held.length; k++) {
				const h = held[k]!;
				if (
					h.length === 5 &&
					h[3] >= GATHER_LANDS &&
					lands[k] === 1 &&
					goesFrom(k, from, beat)
				) {
					goes[k] = true;
					setAt[k] = h[1];
				} else if (
					h.length === 5 &&
					h[3] >= GATHER_LANDS &&
					lands[k] === 1 &&
					h[1] > from
				) {
					// (Stopped on the two of them: his to pivot on either.)
					setAt[k] = Math.min(setAt[k]!, from);
				}
			}
		}
	} else {
		// Under way as it starts: mid-stride - his right foot come down a
		// moment ago, his left a step before that (where he was then, going
		// as he goes now).
		const { beat, down } = beatOf(going, paceAt(from), from);
		const a0 = from - 0.25 * down;
		const a1 = a0 - beat;
		velAtTo(from);
		const vx = velX;
		const vy = velY;
		const c = posAt(from);
		const back = (a1 + down / 2 - from) / 1000;
		const r = rightAt(from, going);
		const w = spreadOf(from, going);
		const at0 = spotFor(0, a0, a0 + down, going);
		const at1 = {
			x: c.x + vx * back - r.x * w,
			y: c.y + vy * back - r.y * w,
		};
		put({
			foot: 1,
			t0: a1,
			t1: a1 + down,
			x: at1.x,
			y: at1.y,
			yaw: toeAt(from, going, 1),
		});
		put({
			foot: 0,
			t0: a0,
			t1: a0 + down,
			x: at0.x,
			y: at0.y,
			yaw: toeAt(from, going, 0),
		});
		next = 1;
		landed = a0;
	}
	let guard = 0;
	// (How far a foot is out to its own side of the other, along his right.)
	const sideOf = (foot: 0 | 1, at: Pt, other: Pt, r: Pt) =>
		((at.x - other.x) * r.x + (at.y - other.y) * r.y) * (foot === 0 ? 1 : -1);
	// Kept to its own side of the other foot, at least so far (feet).
	const keepSide = (
		foot: 0 | 1,
		at: Pt,
		other: Pt,
		r: Pt,
		least: number,
	): Pt => {
		const by = least - sideOf(foot, at, other, r);
		if (by <= 0) {
			return at;
		}
		const k = foot === 0 ? by : -by;
		return { x: at.x + r.x * k, y: at.y + r.y * k };
	};
	// His right as his hips will be over two feet down pointing so - halfway
	// between the ways the two go, each less its toes' turn out (as hipsOver
	// in evaluate.ts turns them). (A foot kept to its own side of the other
	// only along the way he goes can be across it under hips turned between
	// two feet pointing ways apart - the one down still pointing the old way
	// as he comes round, the other coming down pointing the new: his legs
	// crossed, his knees through each other.)
	const legsRight = (foot: 0 | 1, yaw: number, other: FootStep): Pt => {
		const a = yaw - (foot === 0 ? TOE_OUT : -TOE_OUT);
		const b = other.yaw - (other.foot === 0 ? TOE_OUT : -TOE_OUT);
		const mid = Math.atan2(
			Math.sin(a) + Math.sin(b),
			Math.cos(a) + Math.cos(b),
		);
		return { x: -Math.sin(mid), y: Math.cos(mid) };
	};
	// When a foot can first come down at p, from u: his hips no further from
	// it than he reaches (see within) - or u2, if not before. (A foot set
	// where his jump has it, still out of his reach, comes down there once
	// he gets to it - not short of it, pulled in toward his hips, and so in
	// toward the other: coming in sideways, the lead foot down beside the
	// trailing one, his legs crossed through the dip.)
	const reachBy = (p: Pt, u: number, u2: number, reach: number): number => {
		for (let s = u; s < u2; s += GRID) {
			posTo(s);
			if (Math.hypot(p.x - posX, p.y - posY) <= reach) {
				return s;
			}
		}
		return Math.max(u, u2);
	};
	// Where a foot steps to set for his jump (see SET FOR HIS JUMP), at t:
	// where the jump has it - or, the other his pivot foot then (or about to
	// be: this one stepping with the ball in his hands - see HIS PIVOT FOOT),
	// beside that one as the jump has the two, square and as wide (not a
	// second step of the pair, a walk with it).
	const setSpot = (set: SetOn, f: 0 | 1, t: number, pivot = false): Pt => {
		const sf = set.feet;
		const o = f === 0 ? 1 : 0;
		if (!pivot && !pinned(o, t)) {
			return sf[f]!;
		}
		const P = steps[last[o]]!;
		const rx = sf[0]!.x - sf[1]!.x;
		const ry = sf[0]!.y - sf[1]!.y;
		const rl = Math.hypot(rx, ry);
		return offPivot(
			f,
			keepSide(
				f,
				{ x: P.x + sf[f]!.x - sf[o]!.x, y: P.y + sf[f]!.y - sf[o]!.y },
				P,
				rl > 0.01 ? { x: rx / rl, y: ry / rl } : rightAt(t, "stand"),
				SIDE_LEAST * scale,
			),
			t,
		);
	};
	// When he is stood from, between t and u (if he is).
	const restBy = (t: number, u: number): number | undefined => {
		for (let s = t; s <= Math.min(to, u); s += GRID) {
			if (stoodAt(s)) {
				return s;
			}
		}
		return undefined;
	};
	// When his hips are first so far past a foot down at p, from s0 - or
	// never, as far as this looks.
	const outrun = (p: Pt, s0: number, limit: number): number => {
		let was = Infinity;
		for (let s = s0; s <= Math.min(to, s0 + OUTRUN_LOOK); s += GRID) {
			posTo(s);
			const d = Math.hypot(posX - p.x, posY - p.y);
			if (d > limit && d > was) {
				return s;
			}
			was = d;
		}
		return Infinity;
	};
	// A foot down as `s` coming up at `by`: his pivot foot no sooner than the
	// ball has left his hands (his hips over it till then).
	const upFrom = (s: FootStep, by: number): number => {
		const k = Number.isFinite(by) ? heldAt(by) : -1;
		if (k < 0 || pivotAt(by) !== s) {
			return by;
		}
		const till = held[k]![1];
		return outrun(s, by, PIVOT_FREE * scale) < till ? by : till;
	};
	// How long a foot takes from one spot to another (see HOW LONG A FOOT TAKES
	// TO GET THERE).
	const takesTo = (a: Pt, b: Pt): number =>
		swingTakes(Math.hypot(b.x - a.x, b.y - a.y) / scale);
	// AS A STRETCH ENDS BETWEEN TWO STEPS (he goes up off the floor before
	// the next would come down, or into a move with legs of its own): a foot
	// whose time down is over by then comes up when it would and goes on with
	// him - swung through toward where it would come down next, from where he
	// would be then, going on as he goes as it ends. Not drawn left down where
	// it was, out behind him as far as he goes on: his leg stuck straight out
	// back as he takes off, running into a layup or a block. (One down with
	// no end to it stays down - as does one he is still over, up off both
	// feet as it ends: a jump shot.) When it comes down - or `land`, if it
	// stays.
	const beyond = (
		foot: 0 | 1,
		prev: FootStep,
		lift: number,
		land: number,
		mode: Exclude<StepMode, "stand">,
		down: number,
	): number => {
		if (
			!(lift < to) ||
			(x.up &&
				outrun(prev, Math.max(from, prev.t0), trailOf(mode) * scale) >= to)
		) {
			return land;
		}
		const swingLeast = mode === "run" ? SWING_LEAST_RUN : SWING_LEAST;
		// (Going up off the floor as it ends: no further through its swing
		// than halfway as he leaves it - its knee driven on up through, as
		// a man's free leg is taking off, not let down for the floor.)
		const t0 = Math.max(land, lift + swingLeast, x.off ? 2 * to - lift : 0);
		// (Off the path as it ends, carried on by how he goes then: the path
		// is read only to the end.)
		const at = spotFor(foot, t0, t0 + down, mode);
		const mid =
			t0 + down * (mode === "run" ? UNDER_RUN : mode === "walk" ? UNDER : 0.5);
		velAtTo(to);
		const vx = velX;
		const vy = velY;
		const k = (mid - to) / 1000;
		prev.t1 = lift;
		put({
			foot,
			t0,
			t1: Infinity,
			x: at.x + vx * k,
			y: at.y + vy * k,
			yaw: landYaw(toeAt(t0 + down / 2, mode, foot), t0, foot),
		});
		return t0;
	};
	// Each time he bursts off (see HE LOADS, AND GOES), found as far on as it
	// has been looked for.
	const bursts: Going[] = [];
	let looked = 0;
	const burstsBy = (t: number): void => {
		const k = Math.round(GO_OVER / GRID);
		const end = Math.min(n - 1 - k, idx(t));
		for (; looked <= end; looked++) {
			const i = looked;
			velTo(i + k);
			const p = Math.hypot(velX, velY);
			if (p < GO_PACE + (GO_PUSH[0] * GO_OVER) / 1000) {
				continue;
			}
			const ux = velX / p;
			const uy = velY / p;
			velTo(i);
			const v = velX * ux + velY * uy;
			if (v > GO_PACE) {
				continue;
			}
			velTo(i + 1);
			const push = ((p - v) * 1000) / GO_OVER;
			if (velX * ux + velY * uy <= GO_PACE || push < GO_PUSH[0]) {
				continue;
			}
			let j = i;
			while (
				j > 0 &&
				T(i) - T(j - 1) <= LOAD_FROM &&
				paceAt(T(j - 1)) <= LOAD_PACE
			) {
				j--;
			}
			bursts.push({
				t: T(i),
				ux,
				uy,
				hard: clamp01((push - GO_PUSH[0]) / (GO_PUSH[1] - GO_PUSH[0])),
				from: T(j),
				steps: 0,
			});
		}
	};
	// The one he is set for, or going on, at t.
	const burstAt = (t: number): Going | undefined => {
		burstsBy(t + LOAD_FROM + GRID);
		for (let k = bursts.length - 1; k >= 0; k--) {
			const g = bursts[k]!;
			if (g.t + LOAD_PUSH < t) {
				break;
			}
			if (g.from <= t && g.hard > 0) {
				return g;
			}
		}
		return undefined;
	};
	// Where a foot steps with room for his leg beside the men by him (see ROOM
	// BESIDE THE NEXT MAN): as near `at` as leaves it, up at `lifts`, down from
	// t0 to t1 there, pointing `yaw` - and how it goes round them on its way.
	const byLegs = x.beside
		? ROOM_COUNTS.map(() => new Float64Array(ROOM_LEGS * LEG_KEPT))
		: [];
	const byMany = ROOM_COUNTS.map(() => 0);
	const byX = ROOM_COUNTS.map(() => 0);
	const byY = ROOM_COUNTS.map(() => 0);
	const byYaw = ROOM_COUNTS.map(() => 0);
	const myLeg = new Float64Array(LEG_KEPT);
	const roomed = (
		foot: 0 | 1,
		at: Pt,
		lifts: number,
		t0: number,
		t1: number,
		yaw: number,
	): { x: number; y: number; yaw: number; round?: number } => {
		const as = { x: at.x, y: at.y, yaw };
		if (!x.beside || t0 <= from) {
			return as;
		}
		const S = ROOM_SWING.length;
		let any = 0;
		for (let m = 0; m < ROOM_COUNTS.length; m++) {
			const u =
				m < S
					? lifts + (t0 - lifts) * ROOM_SWING[m]!
					: t0 +
						(Number.isFinite(t1) ? t1 - t0 : ROOM_STOOD) * ROOM_DOWN[m - S]!;
			posTo(Math.min(u, to));
			byX[m] = posX;
			byY[m] = posY;
			byMany[m] = u <= to ? x.beside(u, posX, posY, byLegs[m]!) : 0;
			any += byMany[m]!;
		}
		if (any === 0) {
			return as;
		}
		const was = steps[last[foot]]!;
		const o = steps[last[foot === 0 ? 1 : 0]]!;
		const r = legsRight(foot, yaw, o);
		const side = foot === 0 ? 1 : -1;
		posTo(lifts);
		const ax = posX;
		const ay = posY;
		const aYaw = yawAt(lifts);
		for (let m = 0; m <= S; m++) {
			byYaw[m] = yawAt(
				Math.min(to, lifts + (t0 - lifts) * (ROOM_SWING[m] ?? 1)),
			);
		}
		const inAt = (
			m: number,
			px: number,
			py: number,
			wx: number,
			wy: number,
		): number => {
			const legs = byMany[m]!;
			if (legs === 0) {
				return 0;
			}
			let up = 0;
			let toe = yaw;
			if (m < S) {
				const g = SWING;
				g.sx = was.x;
				g.sy = was.y;
				g.sYaw = was.yaw;
				g.nx = px;
				g.ny = py;
				g.nYaw = yaw;
				roundOwn(was.x, was.y, px, py, yaw, o.x, o.y, foot);
				g.wx = wx + OWN_ROUND.x;
				g.wy = wy + OWN_ROUND.y;
				g.ax = ax;
				g.ay = ay;
				g.aYaw = aYaw;
				g.bx = byX[S]!;
				g.by = byY[S]!;
				g.bYaw = byYaw[S]!;
				g.cx = byX[m]!;
				g.cy = byY[m]!;
				g.cYaw = byYaw[m]!;
				g.u = ROOM_SWING[m]!;
				g.ms = t0 - lifts;
				swingInto();
				px = g.x;
				py = g.y;
				up = g.up;
				toe = g.yaw;
			} else if (m === ROOM_COUNTS.length - 1 && Number.isFinite(t1)) {
				up = heelUp(0);
			}
			legInto(
				myLeg,
				0,
				x.height,
				byX[m]!,
				byY[m]!,
				r.x,
				r.y,
				side,
				px,
				py,
				up,
				Math.cos(toe),
				Math.sin(toe),
			);
			let all = 0;
			for (let j = 0; j < legs; j++) {
				const d = legsIn(myLeg, 0, byLegs[m]!, j * LEG_KEPT, ROOM_SPARE);
				all += d * d;
			}
			return (ROOM_COUNTS[m]! * all) / (ROOM_IN * ROOM_IN);
		};
		// (All of it together, from the m'th to before the n'th - on top of
		// `so`, till it is `most`.)
		const inBy = (
			m: number,
			n: number,
			px: number,
			py: number,
			wx: number,
			wy: number,
			so: number,
			most: number,
		): number => {
			for (; m < n && so < most; m++) {
				so += inAt(m, px, py, wx, wy);
			}
			return so;
		};
		const N = ROOM_COUNTS.length;
		const here = inBy(0, N, at.x, at.y, 0, 0, 0, Infinity);
		if (here === 0) {
			return as;
		}
		const hx = byX[S]!;
		const hy = byY[S]!;
		const reach = Math.max(
			REACH_MOST * scale,
			Math.hypot(at.x - hx, at.y - hy),
		);
		const least = Math.min(ROOM_SIDE * scale, sideOf(foot, at, o, r));
		const most = ROOM_MOST * scale;
		const pivot =
			pivotAt(t0)?.foot === o.foot ? PIVOT_STRIDE * scale : Infinity;
		const off = nearestRoom((dx, dy, best) => {
			const px = at.x + dx;
			const py = at.y + dy;
			const d2 = dx * dx + dy * dy;
			if (
				d2 > most * most ||
				Math.hypot(px - hx, py - hy) > reach ||
				Math.hypot(px - o.x, py - o.y) > pivot ||
				((px - o.x) * r.x + (py - o.y) * r.y) * side < least
			) {
				return Infinity;
			}
			return inBy(0, N, px, py, 0, 0, d2 / (ROOM_OFF * ROOM_OFF), best);
		}, here);
		const spot = { x: at.x + off.x, y: at.y + off.y, yaw };
		// (And on its way there, out round them - not in across his own other
		// leg.)
		const through = inBy(0, S, spot.x, spot.y, 0, 0, 0, Infinity);
		if (through === 0) {
			return spot;
		}
		const past =
			(((was.x + spot.x) / 2 - o.x) * r.x +
				((was.y + spot.y) / 2 - o.y) * r.y) *
			side;
		const go = nearestRoom((wx, wy, best) => {
			const d2 = wx * wx + wy * wy;
			const out = (wx * r.x + wy * r.y) * side;
			return d2 > most * most || (out < 0 && past + out < ROOM_PAST * scale)
				? Infinity
				: inBy(0, S, spot.x, spot.y, wx, wy, d2 / (ROOM_OFF * ROOM_OFF), best);
		}, through);
		return go.x === 0 && go.y === 0
			? spot
			: { ...spot, round: packGoes(go.x, go.y) };
	};
	// How far his right foot is out to the right of his left, as he is turned
	// at t (feet).
	const across = (R: Pt, L: Pt, t: number): number => {
		const r = rightAt(t, "stand");
		return (R.x - L.x) * r.x + (R.y - L.y) * r.y;
	};
	let done = false;
	const finish = () => {
		// (Whatever is down as it ends stays down.)
		for (const f of [0, 1] as const) {
			const s = steps[last[f]]!;
			if (s.t1 >= to) {
				s.t1 = Infinity;
			}
		}
		done = true;
	};
	let upTo = from;
	const through = (want: number, past = SETTLED) => {
		if (done || want + past <= upTo) {
			return;
		}
		upTo = Math.min(to, want + past);
		planTo(upTo);
		if (t >= to) {
			finish();
		}
	};
	const planTo = (limit: number) => {
		while (t < limit && guard++ < 1e6) {
			// (Hopped onto the two of them with it: both stay.)
			if (hopped(t)) {
				t += GRID * 2;
				continue;
			}
			// HE LOADS (see HE LOADS, AND GOES) - not with the ball in his hands,
			// nor in a stance of his move's own, nor set for his jump.
			const go =
				heldAt(t) < 0 &&
				!(held.length > 0 && gathering(t)) &&
				!setAtOf(t) &&
				!ownAt(t)
					? burstAt(t)
					: undefined;
			if (go && t < go.t) {
				apart(() => {
					const R = steps[last[0]]!;
					const L = steps[last[1]]!;
					posTo(go.t);
					const hx = posX;
					const hy = posY;
					// (How far behind where he goes from a spot is.)
					const behind = (p: Pt) => (hx - p.x) * go.ux + (hy - p.y) * go.uy;
					const spot = (f: 0 | 1, back: number, land: number): Pt => {
						const r = rightAt(land, "stand");
						const w = spreadOf(land, "stand") * (f === 0 ? 1 : -1);
						// (Out to its side as he stands; and back from there, along the
						// way he goes, as far as it takes.)
						const at = { x: hx + r.x * w, y: hy + r.y * w };
						const by = back * scale - behind(at);
						return within({ x: at.x - go.ux * by, y: at.y - go.uy * by }, land);
					};
					const set = (f: 0 | 1, at: Pt, land: number) => {
						// (On its own side of the other as he stands - and as he will be
						// turned by the time he goes.)
						const other = steps[last[f === 0 ? 1 : 0]]!;
						for (const u of [land, go.t]) {
							at = keepSide(
								f,
								at,
								other,
								rightAt(u, "stand"),
								LOAD_WIDE * scale,
							);
						}
						const yaw = landYaw(toeAt(land, "stand", f), land, f);
						const lifts = steps[last[f]]!.t1;
						const spot = roomed(f, at, lifts, land, Infinity, yaw);
						put({ foot: f, t0: land, t1: Infinity, ...spot });
						landed = Math.max(landed, land);
					};
					// (Which is the one behind: the side away from where he goes - going
					// straight on or back, the one further back already.)
					const r = rightAt(go.t, "stand");
					const out = go.ux * r.x + go.uy * r.y;
					const rear: 0 | 1 =
						behind(R) - behind(L) >= LOAD_SIDE * out * scale ? 0 : 1;
					const front: 0 | 1 = rear === 0 ? 1 : 0;
					// (The one ahead of him left as far ahead as it was, near enough.)
					const lead = Math.min(
						0,
						Math.max(-LOAD_AHEAD, behind(front === 0 ? R : L) / scale),
					);
					const want = (f: 0 | 1) =>
						f === rear
							? Math.min(LOAD_BACK, LOAD_APART + lead) * go.hard
							: lead;
					const up = [R, L].find((s) => s.t1 <= t);
					if (up) {
						const at = spot(up.foot, want(up.foot), t);
						const land = Math.max(t, up.t1 + takesTo(up, at));
						if (land <= go.t - LOAD_LEAST) {
							set(up.foot, spot(up.foot, want(up.foot), land), land);
							return;
						}
					} else {
						R.t1 = Infinity;
						L.t1 = Infinity;
						// (The one behind back far enough, first; the other not left back
						// with it - one that is out ahead of him, or further back than
						// it takes, is as good, and stays where it is.)
						const off = ([R, L] as const).map((s, f) => {
							const by = (want(f as 0 | 1) - behind(s)) / scale;
							return Math.max(0, f === rear ? by : -by);
						});
						// (Or his feet across one another once he has turned to go.)
						const cross = across(R, L, go.t) < 0;
						const f = cross || off[rear]! > LOAD_OFF ? rear : front;
						const s = f === 0 ? R : L;
						const land =
							t +
							Math.max(
								LOAD_STEP,
								takesTo(s, spot(f, want(f), Math.min(to, t + LOAD_STEP))),
							);
						if (
							(cross || off[f]! > LOAD_OFF) &&
							go.steps < 2 &&
							s.t0 + DOWN_LEAST <= t &&
							(f === 0 ? L : R).t0 + LOAD_DOWN <= t &&
							land <= go.t - LOAD_LEAST
						) {
							go.steps++;
							s.t1 = t;
							set(f, spot(f, want(f), land), land);
							t = land;
							return;
						}
					}
					t += GRID;
				});
				continue;
			}
			let how = modeAt(t);
			// (Gone round across the way he faces by the time this step comes
			// down, or back out of it - up on his feet, not down in his stance:
			// stepped as he goes then - not a walking step out across in front
			// of him, its toes round the way he goes, onto feet he is sliding
			// on by then, his legs crossed.)
			// (Nor, turned round to back off by the time it comes down, a running
			// step pointing the way he goes - back behind him, his foot down
			// the wrong way round: backpedalled, his toes the way he faces.)
			if (how === "walk" || how === "run" || how === "slide") {
				const at = Math.min(to, t + beatOf(how, paceAt(t), t).beat);
				const then = modeAt(at);
				if (
					(then === "slide") !== (how === "slide") &&
					(then === "walk" || then === "run" || then === "slide") &&
					!stanceAt(t) &&
					!stanceAt(at)
				) {
					how = then;
				} else if (then === "back" && how !== "slide") {
					how = then;
				}
			}
			if (how === "stand") {
				// Stood: a foot still up comes down under him; one down stays.
				apart(() => {
					for (const f of [0, 1] as const) {
						const s = steps[last[f]]!;
						if (s.t1 === Infinity) {
							continue;
						}
						if (s.t1 > t) {
							s.t1 = Infinity;
							continue;
						}
						let land = Math.min(to, Math.max(t, s.t1 + SWING_LEAST));
						const o = steps[last[f === 0 ? 1 : 0]]!;
						const set = setAtOf(land);
						const hisAt = () =>
							set ? setSpot(set, f, land) : ownAt(land)?.[f];
						let his = hisAt();
						const under = () =>
							keepSide(
								f,
								his ?? spotFor(f, land, land + 400, "stand"),
								o,
								rightAt(land, "stand"),
								SIDE_LEAST * scale,
							);
						let at = under();
						const takes = s.t1 + takesTo(s, at);
						if (takes > land) {
							land = Math.min(to, takes);
							his = hisAt();
							at = under();
						}
						const yaw = set ? setToe(set, f) : toeAt(land, "stand", f);
						const spot = his
							? { x: at.x, y: at.y, yaw }
							: roomed(f, at, s.t1, land, Infinity, yaw);
						put({ foot: f, t0: land, t1: Infinity, ...spot });
						landed = Math.max(landed, land);
					}
					const R = steps[last[0]]!;
					const L = steps[last[1]]!;
					// ... about to go up off both feet, or be run into, set for it:
					// each foot off where that has it steps there, down by the time he must be
					// set (the further off first, the other SET_Q after) - and once
					// he is, no step at all. (The ball in his hands, as the travel
					// rule has him: only the free foot, beside his pivot foot - see
					// setSpot.)
					const set = setAtOf(t);
					if (set) {
						const k0 = heldAt(t);
						const holding = k0 >= 0 && !broke[k0];
						const pivot: 0 | 1 | undefined = pinned(0, t)
							? 0
							: pinned(1, t)
								? 1
								: undefined;
						const sf = set.feet;
						const off = ([R, L] as const).map((s, f) =>
							s.t0 <= t && f !== pivot
								? Math.hypot(sf[f]!.x - s.x, sf[f]!.y - s.y)
								: 0,
						);
						const foot = freeOf(off[0]! >= off[1]! ? 0 : 1, t);
						const want = setSpot(set, foot, t, holding);
						off[foot] = Math.hypot(
							want.x - steps[last[foot]]!.x,
							want.y - steps[last[foot]]!.y,
						);
						const far = OWN_OFF * scale;
						const k = holding
							? off[foot]! > far
								? 1
								: 0
							: (off[0]! > far ? 1 : 0) + (off[1]! > far ? 1 : 0);
						const { end } = set;
						const takes = Math.max(
							OWN_SWING[0],
							takesTo(steps[last[foot]]!, want),
						);
						const land = reachBy(
							want,
							Math.max(
								Math.min(t + takes, Math.max(end, t + OWN_SWING[0])),
								Math.min(set.by, end) - (k - 1) * SET_Q,
							),
							end,
							set.reach,
						);
						if (k > 0 && t - landed >= OWN_STAY && land <= end) {
							if (land - t > Math.max(OWN_SWING[1], takes)) {
								t += GRID;
								return;
							}
							const at = within(
								setSpot(set, foot, land, holding),
								land,
								set.reach,
							);
							steps[last[foot]]!.t1 = t;
							put({
								foot,
								t0: land,
								t1: Infinity,
								x: at.x,
								y: at.y,
								yaw: setToe(set, foot),
								set: true,
							});
							landed = land;
							next = foot === 0 ? 1 : 0;
							t = land;
							return;
						}
						if (t >= set.by) {
							R.t1 = Infinity;
							L.t1 = Infinity;
							t = set.till;
							return;
						}
						t += GRID * 2;
						return;
					}
					// ... in a stance of his move's own, a step to where it has a foot
					// he is too far off (the further off of the two) - when it takes it.
					const own = ownAt(Math.min(to, t + OWN_AHEAD));
					if (own) {
						const off = ([R, L] as const).map((s, f) =>
							s.t0 <= t && t - s.t0 >= OWN_STAY
								? Math.hypot(own[f]!.x - s.x, own[f]!.y - s.y)
								: 0,
						);
						// (Not his pivot foot, the ball in his hands.)
						const foot = freeOf(off[0]! >= off[1]! ? 0 : 1, t);
						if (
							off[foot]! > OWN_OFF * scale &&
							t + OWN_SWING[0] < to &&
							t - landed >= OWN_STAY
						) {
							// (Down once his move has it still - or as late as a step
							// takes.)
							const takes = takesTo(steps[last[foot]]!, own[foot]!);
							let land = Math.min(to - GRID, t + Math.max(OWN_SWING[0], takes));
							const most = Math.min(to, t + Math.max(OWN_SWING[1], takes));
							for (; land + GRID <= most; land += GRID) {
								const a = ownAt(land)?.[foot];
								const b = ownAt(land + GRID)?.[foot];
								if (
									!a ||
									!b ||
									Math.hypot(b.x - a.x, b.y - a.y) < (OWN_STILL * GRID) / 1000
								) {
									break;
								}
							}
							const o = foot === 0 ? L : R;
							const at = offPivot(
								foot,
								keepSide(
									foot,
									ownAt(land)?.[foot] ?? own[foot]!,
									o,
									rightAt(land, "stand"),
									(SIDE_LEAST / 2) * scale,
								),
								t,
							);
							steps[last[foot]]!.t1 = t;
							put({
								foot,
								t0: land,
								t1: Infinity,
								x: at.x,
								y: at.y,
								yaw: toeAt(land, "stand", foot),
							});
							landed = land;
							next = foot === 0 ? 1 : 0;
							t = land;
							return;
						}
						t += GRID * 2;
						return;
					}
					// ... and otherwise a step only to stay over his feet: his weight
					// off them, or a foot turned from the way he will face as it comes
					// down.
					const c = posAt(Math.min(to, t + 150));
					const mid = { x: (R.x + L.x) / 2, y: (R.y + L.y) / 2 };
					const off = Math.hypot(c.x - mid.x, c.y - mid.y) / scale;
					const ahead = Math.min(to, t + TURN_STEP);
					const tR = wrap(toeAt(ahead, "stand", 0) - R.yaw);
					const tL = wrap(toeAt(ahead, "stand", 1) - L.yaw);
					// (On his pivot foot, the ball in his hands: only the other steps,
					// round it - the pivot foot turns on its ball under him as he
					// comes round, as it is drawn.)
					const pivot: 0 | 1 | undefined = pinned(0, t)
						? 0
						: pinned(1, t)
							? 1
							: undefined;
					const turning =
						pivot === undefined
							? Math.max(Math.abs(tR), Math.abs(tL)) > STAY_TURN
							: Math.abs(pivot === 0 ? tL : tR) > STAY_TURN;
					const step = turning ? TURN_STEP : SET_STEP;
					// (Or, on a handler's base or up on the man with the ball, to set his
					// feet as wide as that is.)
					const wide =
						onBallAt(t) > 0
							? spreadOf(t, "stand") / scale
							: based(t, "stand", SPREAD.stand);
					const rr = rightAt(t, "stand");
					const apart = Math.abs((R.x - L.x) * rr.x + (R.y - L.y) * rr.y);
					const narrow =
						wide > SPREAD.stand * 1.15 && apart < BASE_KEEP * 2 * wide * scale;
					// (Or to settle: sinking into his stance as the ball comes his way,
					// or standing up out of it. See moves/poise.ts.)
					const waits = 2 * spreadOf(t, "stand");
					// (Just stopped, he stands as wide as he set them for that: they come
					// in from there little by little.)
					const settles =
						apart < SETTLE_OUT * waits ||
						(apart > SETTLE_IN * waits &&
							apart >
								SETTLE_IN *
									(waits + 2 * bracedLately(t, waits / 2 / scale) * scale));
					// (Wide, his weight can go further over before he must.)
					const over = Math.max(STAY_OVER, (STAY_WIDE * apart) / scale);
					if (
						R.t0 <= t &&
						L.t0 <= t &&
						(off > over || turning || narrow || settles) &&
						t - landed >= step
					) {
						let land = Math.min(to, t + step);
						const want = ([0, 1] as const).map((f) =>
							spotFor(f, land, land + 400, "stand"),
						);
						const d0 = Math.hypot(want[0]!.x - R.x, want[0]!.y - R.y);
						const d1 = Math.hypot(want[1]!.x - L.x, want[1]!.y - L.y);
						let foot: 0 | 1 = d0 >= d1 ? 0 : 1;
						if (turning) {
							// (The foot further off round, the one on the side he turns
							// to - his right, turning his yaw on - if they are about as
							// far: then the other, a foot at a time.)
							const lead: 0 | 1 = tR + tL >= 0 ? 0 : 1;
							const by = Math.abs(tR) - Math.abs(tL);
							foot = Math.abs(by) < TURN_EVEN ? lead : by > 0 ? 0 : 1;
						}
						const o = foot === 0 ? L : R;
						let at: Pt;
						if (pivot === undefined) {
							at = keepSide(
								foot,
								want[foot]!,
								o,
								rightAt(land, "stand"),
								SIDE_LEAST * scale,
							);
						} else {
							// The free foot, set so his hips are over the middle of the
							// two, and as far off the other as he stands, on its own side
							// of it: a base to hold it on, his weight over near the pivot
							// foot or on past it, never the one right up against the other
							// - and, near enough there already and not turned off, left
							// there.
							foot = pivot === 0 ? 1 : 0;
							const P = pivot === 0 ? R : L;
							const F = pivot === 0 ? L : R;
							const c1 = posAt(land);
							const on = { x: 2 * c1.x - P.x, y: 2 * c1.y - P.y };
							const r = rightAt(land, "stand");
							const ahead = (on.x - P.x) * r.y - (on.y - P.y) * r.x;
							const base = 2 * spreadOf(land, "stand");
							at = offPivot(
								foot,
								keepSide(
									foot,
									on,
									P,
									r,
									Math.max(
										SIDE_LEAST * scale,
										Math.sqrt(Math.max(0, base * base - ahead * ahead)),
									),
								),
								t,
							);
							if (
								!turning &&
								Math.hypot(at.x - F.x, at.y - F.y) < PIVOT_STAY * scale
							) {
								t += GRID * 2;
								return;
							}
						}
						land = Math.min(
							to,
							Math.max(land, t + takesTo(steps[last[foot]]!, at)),
						);
						const yaw = toeAt(land, "stand", foot);
						const spot = roomed(foot, at, t, land, Infinity, yaw);
						steps[last[foot]]!.t1 = t;
						put({ foot, t0: land, t1: Infinity, ...spot });
						landed = land;
						next = foot === 0 ? 1 : 0;
						t = land;
						return;
					}
					t += GRID * 2;
				});
				continue;
			}
			// Going: the next step on his own beat (sliding, quick short steps).
			// (On the beat of how fast he is going over this step, not as it
			// starts: getting going hard, his steps quicken with him.)
			const mode: Exclude<StepMode, "stand"> =
				how === "walk" &&
				paceAt(Math.min(to, t + beatOf(how, paceAt(t), t).beat)) >= RUN_FROM
					? "run"
					: how;
			const { beat: beat0 } = beatOf(mode, paceAt(t), t);
			const pace = paceAt(Math.min(to, t + beat0 / 2));
			// (Sliding, how much the foot to come is the one he leads with - and
			// the one he is on, the other way about.)
			const due = next;
			const lead = mode === "slide" ? leads(due, t) : 0;
			const uneven = x.uneven?.(landed) ?? 1;
			const long =
				mode === "slide" || mode === "back"
					? uneven
					: 1 + (uneven - 1) * UNEVEN_OF[mode];
			stray = Math.max(
				-STRAYS_MOST,
				Math.min(STRAYS_MOST, x.strays?.(landed) ?? 0),
			);
			const { beat: usual, down: downUsual } = beatOf(mode, pace, t, lead);
			const even = usual * long;
			late = even - usual;
			const downNext = downUsual * long;
			const downLast =
				lead === 0 ? downNext : beatOf(mode, pace, t, -lead).down * long;
			const own = mode === "slide" ? even * 2 * slideShare(next, t) : even;
			// (His steps with the ball in his hands, taken as strides - and as
			// far past a foot as a runner goes.)
			const strides = held.length > 0 && gathering(landed);
			const trail = (strides ? TRAIL_RUN : trailOf(mode)) * scale;
			const beat1 =
				held.length > 0
					? beatInto(
							landed,
							strides
								? Math.max(own, 1000 / gatherRate(mode, paceAt(t), x.cadence))
								: own,
						)
					: own;
			// (Going up off the run: see UP OFF A STEP.)
			const ups = offPace > 0 && mode === "run";
			const beat = ups ? beatOff(landed, beat1) : beat1;
			// (Off both feet between the two: running - or sliding or going back
			// quick, as long as his beat leaves between one foot's time down and
			// the next.)
			const flight =
				mode === "run" || (strides && paceAt(t) >= RUN_FROM)
					? FLIGHT_MOST
					: mode === "walk"
						? 0
						: Math.min(FLIGHT_MOST, Math.max(0, beat - downLast));
			const swingLeast = mode === "run" ? SWING_LEAST_RUN : SWING_LEAST;
			const R = steps[last[0]]!;
			const L = steps[last[1]]!;
			if (held.length > 0) {
				R.t1 = upFrom(R, R.t1);
				L.t1 = upFrom(L, L.t1);
			}
			const setOff = R.t1 === Infinity && L.t1 === Infinity;
			// (On the step he goes up off already: down till he does, the other
			// leg on through.)
			if (ups && !setOff) {
				const on = L.t0 > R.t0 ? L : R;
				const o = on === R ? L : R;
				if (
					on.t1 > t &&
					to - on.t0 <= offMost &&
					to - offDown - on.t0 < beat1 * OFF_ROOM &&
					outrun(on, Math.max(t, on.t0), trail) >= to
				) {
					on.t1 = Infinity;
					beyond(o.foot, o, o.t1, on.t0 + beat, mode, downNext);
					t = to;
					break;
				}
			}
			if (setOff && paceAt(t) < STOOD / 2 && t + GRID < to) {
				// (Set off as he gets going - not a foot up a moment before he
				// moves, to come down as he only starts to.)
				t += GRID;
				continue;
			}
			// (Off both his feet, till he is well past the one behind, or out over
			// the two of them as far as men go.)
			if (setOff && go) {
				posTo(t);
				const byR = (posX - R.x) * go.ux + (posY - R.y) * go.uy;
				const byL = (posX - L.x) * go.ux + (posY - L.y) * go.uy;
				if (
					Math.max(byR, byL) < LOAD_TRAIL * scale &&
					(byR + byL) / 2 < LOAD_OVER * scale &&
					// (Turned over them till his legs would cross, he steps.)
					across(R, L, t) > 0 &&
					t < go.t + LOAD_PUSH * go.hard &&
					t + GRID < to
				) {
					t += GRID;
					continue;
				}
			}
			const r = rightAt(t, mode);
			if (setOff && go) {
				// The one behind brought through first - unless he is still side on
				// to his way as it would come down: across in front of the other
				// then, his legs crossed. He opens up with the near one instead,
				// off the far one.
				const o = rightAt(t + LOAD_STEP, mode);
				const side = go.ux * o.x + go.uy * o.y;
				next =
					Math.abs(side) > LOAD_OPEN
						? side > 0
							? 0
							: 1
						: (R.x - L.x) * go.ux + (R.y - L.y) * go.uy <= 0
							? 0
							: 1;
			} else if (setOff) {
				velAtTo(t + 100);
				const vx = velX;
				const vy = velY;
				if (mode === "run" || mode === "walk") {
					// Setting off forward: the foot further back steps first.
					const c = posAt(t);
					const back = (s: FootStep) => (s.x - c.x) * vx + (s.y - c.y) * vy;
					next = back(R) <= back(L) ? 0 : 1;
				} else {
					// Across or back: the foot on the side he goes steps out first.
					next = vx * r.x + vy * r.y >= 0 ? 0 : 1;
				}
			}
			// (Never his pivot foot, the ball in his hands: the other steps
			// again, round it.)
			next = freeOf(next, t);
			const [down, downOther] =
				next === due ? [downNext, downLast] : [downLast, downNext];
			let land = setOff
				? t + Math.max(swingLeast, even * 0.6)
				: Math.max(t, landed + beat);
			// (And down before he is past the foot he is on - or, running, only
			// a moment's flight after it comes up.)
			let past = Infinity;
			{
				const o = steps[last[next === 0 ? 1 : 0]]!;
				if (o.t1 > t) {
					const out = outrun(o, Math.max(t, o.t0), trail);
					past = out;
					// (A longer step than his own: the foot he is on down that
					// much longer for it.)
					if (beat > own && Number.isFinite(o.t1)) {
						o.t1 = Math.max(o.t1, Math.min(out, o.t1 + beat - own));
					}
					land = Math.min(land, out + flight);
					// (Walking, down before the other comes up, too: a foot always on
					// the floor, never both off it at once, a hop in his walk. A
					// walker's stride has no
					// flight in it; a runner's does.)
					if (flight === 0 && mode === "walk" && o.t1 < land) {
						o.t1 = land;
					}
					// (And it up off the floor as he gets past it, as any step's
					// is, if that is before this one comes down - one set as he
					// stood, or came down from a jump, too: not held down there
					// till this one lands, his leg stuck out behind him as he
					// bursts into a run.)
					if (out < Math.min(o.t1, land) && !pinned(o.foot, out)) {
						o.t1 = Math.max(o.t0 + DOWN_LEAST, out);
					}
				}
			}
			// (And, turning as he goes, down by the time he has come round
			// TURN_LAND off the foot that steps - not walked on round over a
			// foot left pointing the old way till it points back behind him.)
			// (Not his steps with it, or the last before it: those are timed to
			// it - he comes round on them.)
			if (mode !== "run" && !setOff && beat === own) {
				const mine = steps[last[next]]!;
				for (let s = t; s < land; s += GRID) {
					if (Math.abs(wrap(toeAt(s, mode, next) - mine.yaw)) > TURN_LAND) {
						land = Math.min(
							land,
							Math.max(s, mine.t1 > t ? t + swingLeast : t),
						);
						break;
					}
				}
			}
			// THE TIME IT TAKES (see HOW LONG A FOOT TAKES TO GET THERE): up sooner
			// for it - as soon as he is on the other, or as long before as he is off
			// both - and if that is not enough down later, he on the other so much
			// longer, as far past it as he goes.
			let spot0: Pt | undefined;
			let spotLand = Number.NaN;
			const mine = steps[last[next]]!;
			const onto = steps[last[next === 0 ? 1 : 0]]!;
			let soonest = Math.max(
				mine.t0 + DOWN_LEAST,
				setOff ? t : Math.min(t - flight, mine.t1),
			);
			if (
				apartDone(() => {
					{
						const mid = land + down * UNDER;
						posTo(mid);
						const guess = Math.hypot(posX - mine.x, posY - mine.y) / scale;
						if (land - soonest < swingTakes(guess + SWING_GUESS)) {
							const most =
								strides || beat !== own
									? land
									: (onto.t1 > t ? past : land) +
										(mode === "walk" ? flight : Math.max(flight, OFF_BOTH));
							for (let k = 0; k < 2; k++) {
								spot0 = spotFor(next, land, land + down, mode);
								spotLand = land;
								const takes = takesTo(mine, spot0);
								// (Setting off, both his feet still under him: up a moment
								// sooner, him already on his way.)
								while (
									setOff &&
									most - soonest < takes &&
									soonest - GRID >=
										Math.max(mine.t0 + DOWN_LEAST, onto.t0 + LOAD_DOWN) &&
									paceAt(soonest - GRID) > STOOD
								) {
									soonest -= GRID;
								}
								if (land >= most || land - soonest >= takes) {
									break;
								}
								land = Math.min(most, soonest + takes);
							}
							if (flight === 0 && onto.t1 < land) {
								onto.t1 = land;
							}
						}
					}
					// (The first he has with it reached for, down a little later, if that
					// is what it takes to go on from it - see HE GATHERS IT ON HIS STEPS.)
					for (let k = 0; k < held.length; k++) {
						const h = held[k]!;
						if (
							h.length !== 5 ||
							h[3] < GATHER_LANDS ||
							lands[k]! > 0 ||
							land <= h[2] ||
							land >= Math.min(setAt[k]!, goneBy(k))
						) {
							continue;
						}
						const by = Math.min(land + GATHER_HANG, setAt[k]!, goneBy(k));
						for (let u = land; u < by; u += GRID) {
							if (servesAt(k, u, strideOf(mode, u, beat))) {
								if (u > land) {
									const o = steps[last[next === 0 ? 1 : 0]]!;
									o.t1 = Math.max(
										o.t1,
										Math.min(
											u,
											outrun(o, Math.max(t, o.t0), TRAIL_RUN * scale),
										),
									);
									land = u;
								}
								break;
							}
						}
					}
					// (And off again on the steps he has with it, the next not down till
					// it has gone - see HE GATHERS IT ON HIS STEPS: that foot carried on
					// through a little longer, up off the one he goes on.)
					for (let k = 0; k < held.length; k++) {
						const h = held[k]!;
						if (h.length !== 5 || !goes[k] || pivots[k] || lands[k]! < h[4]) {
							continue;
						}
						const end = goneBy(k) + GRID;
						if (land <= h[2] || land >= end) {
							continue;
						}
						const o = steps[last[next === 0 ? 1 : 0]]!;
						if (end - land > GATHER_HANG) {
							// (Slower off again than he was: stopped on that one after all.)
							goes[k] = false;
							if (
								o.t0 > h[2] &&
								o.t1 > t &&
								outrun(o, o.t0, PIVOT_FREE * scale) >= goneBy(k)
							) {
								pivots[k] = o;
								setAt[k] = o.t0;
								o.t1 = Infinity;
							}
							continue;
						}
						o.t1 = Math.max(
							o.t1,
							Math.min(end, outrun(o, Math.max(t, o.t0), TRAIL_RUN * scale)),
						);
						land = end;
					}
					// HE STOPS ON TWO (see TWO_HARD).
					const halt = go || setOff ? undefined : haltAt(t);
					if (halt !== undefined && halt < to) {
						const c = posAt(halt);
						const ux = haltX;
						const uy = haltY;
						const o = steps[last[next === 0 ? 1 : 0]]!;
						const prev = steps[last[next]]!;
						const onIt =
							o.t1 > t &&
							(o.x - c.x) * ux + (o.y - c.y) * uy >= TWO_HOLDS * scale;
						const stood = spreadOf(halt, "stand") / scale;
						const plantTo = (foot: 0 | 1, at: number): Pt => {
							const rr = rightAt(at, "stand");
							const w =
								Math.max(stood, Math.min(BRACED_MOST, stood + BRAKED_SPREAD)) *
								scale *
								(foot === 0 ? 1 : -1);
							const side = (ux * rr.y - uy * rr.x) * w;
							const a = restAhead(foot, rr, ux, uy);
							const other = steps[last[foot === 0 ? 1 : 0]]!;
							return keepSide(
								foot,
								within(
									{ x: c.x + ux * a - uy * side, y: c.y + uy * a + ux * side },
									at,
								),
								other,
								rr,
								SIDE_LEAST * 2 * scale,
							);
						};
						const plant = (foot: 0 | 1, at: number, lifts: number) => {
							const yaw = landYaw(toeAt(at, "stand", foot), at, foot);
							const spot = roomed(
								foot,
								plantTo(foot, at),
								lifts,
								at,
								Infinity,
								yaw,
							);
							put({ foot, t0: at, t1: Infinity, ...spot });
							landed = at;
						};
						const liftOf = (s: FootStep, by: number) =>
							upFrom(s, Math.max(s.t0 + DOWN_LEAST, Math.min(s.t1, by)));
						// (When he is near enough where he stops to plant for it.)
						let near = t;
						while (near < halt) {
							posTo(near);
							if ((c.x - posX) * ux + (c.y - posY) * uy <= TWO_FROM * scale) {
								break;
							}
							near += GRID;
						}
						if (onIt) {
							const lift = liftOf(prev, t);
							const l1 = Math.max(
								o.t0 + TWO_Q,
								lift + takesTo(prev, plantTo(next, halt)),
							);
							if (l1 < Math.min(to, halt + TWO_AFTER)) {
								prev.t1 = lift;
								o.t1 = Infinity;
								plant(next, l1, lift);
								next = next === 0 ? 1 : 0;
								t = Math.max(halt, l1);
								return true;
							}
						} else if (near <= land + beat * TWO_LATE) {
							const takes = takesTo(prev, plantTo(next, near));
							const lift = liftOf(prev, Math.max(soonest, near - takes));
							const l1 = Math.max(near, lift + takes);
							if (l1 < halt) {
								o.t1 = Math.max(
									liftOf(o, l1),
									Math.min(
										l1 - FLIGHT_MOST,
										outrun(o, Math.max(t, o.t0), trail),
									),
								);
								prev.t1 = lift;
								plant(next, l1, lift);
								const two = o.foot;
								const l2 = Math.max(
									l1 + TWO_Q,
									o.t1 + takesTo(o, plantTo(two, halt)),
								);
								if (l2 < halt + TWO_AFTER) {
									plant(two, Math.min(l2, to), o.t1);
									t = Math.max(halt, l2);
								} else {
									t = l1;
									next = o.foot;
								}
								return true;
							}
						}
					}
					return false;
				})
			) {
				continue;
			}
			// HIS 1-2 INTO HIS JUMP (see SET FOR HIS JUMP): this step comes down
			// nearer SET_Q before he must be set than the next would - so it is
			// his last but one, down then (a little later or sooner than his
			// beat has it), where his jump has this foot; and the other's down
			// SET_Q after it where it has that one (if it is not there
			// already). And that is all: on both feet till he goes up. (Not
			// down early on his beat, a step or more ahead of his dip, where
			// his hips will be at the bottom of it: planted out in front of him
			// that far, and his hips run on over them.)
			// (Or into his base, to be run into: see SET TO BE RUN INTO.)
			const set = setAtOf(land);
			if (
				apartDone(() => {
					if (
						set &&
						land + beat / 2 >= set.by - SET_Q &&
						(set === jump || t < set.end)
					) {
						const { feet: sf, end } = set;
						const prev = steps[last[next]]!;
						const o = steps[last[next === 0 ? 1 : 0]]!;
						let l1 = reachBy(
							setSpot(set, next, t),
							Math.min(
								end,
								Math.max(t, prev.t0 + DOWN_LEAST + SET_SWING, set.by - SET_Q),
							),
							end,
							set.reach,
						);
						const two = o.foot;
						// (One of his two steps with it taken already: both down as the
						// other, a hop into it - not two steps more - once both can be.)
						const hop = held.some(
							(h, k) =>
								h.length === 5 &&
								h[2] < o.t0 &&
								l1 < h[1] &&
								lands[k]! >= GATHER_LANDS - 1 &&
								!pivots[k],
						);
						if (hop && !pinned(two, l1)) {
							l1 = Math.max(
								l1,
								reachBy(sf[two]!, l1, end, set.reach) - SET_HOP,
							);
						}
						const takes1 = takesTo(prev, setSpot(set, next, l1));
						let lift = upFrom(
							prev,
							Math.max(
								soonest,
								Math.min(
									setOff || prev.t1 === Infinity ? t : prev.t1,
									l1 - Math.max(swingLeast, takes1),
								),
							),
						);
						// (Down by the time he must be, if he has to be quick about it.)
						l1 = Math.max(
							l1,
							lift + SET_SWING,
							Math.min(set.by, lift + takes1),
						);
						prev.t1 = lift;
						const at1 = within(setSpot(set, next, l1), l1, set.reach);
						put({
							foot: next,
							t0: l1,
							t1: Infinity,
							x: at1.x,
							y: at1.y,
							yaw: setToe(set, next),
							set: true,
						});
						landed = l1;
						// (Not his pivot foot, the ball in his hands - see HIS PIVOT
						// FOOT.)
						if (
							!pinned(two, l1) &&
							(Number.isFinite(o.t1) ||
								Math.hypot(sf[two]!.x - o.x, sf[two]!.y - o.y) >
									OWN_OFF * scale)
						) {
							const l2 = reachBy(
								sf[two]!,
								Math.max(
									l1 + SET_HOP,
									Math.min(
										end,
										hop
											? l1 + SET_HOP
											: Math.max(l1 + SET_Q, Math.min(set.by, l1 + beat)),
									),
								),
								end,
								set.reach,
							);
							lift = Math.max(
								o.t0 + DOWN_LEAST,
								Math.min(
									Number.isFinite(o.t1) ? o.t1 : l1,
									l2 - SET_SWING,
									Math.max(l1 - SET_HOP, l2 - takesTo(o, sf[two]!)),
								),
							);
							o.t1 = lift;
							const at2 = within(sf[two]!, l2, set.reach);
							put({
								foot: two,
								t0: l2,
								t1: Infinity,
								x: at2.x,
								y: at2.y,
								yaw: setToe(set, two),
								set: true,
							});
							landed = l2;
						} else {
							o.t1 = Infinity;
						}
						t = Math.max(landed, set.till);
						return true;
					}
					// Pulling up before then: this foot comes down beside the other, set,
					// and the other - braking - stays down.
					const rest = setOff ? undefined : restBy(t, land);
					if (rest !== undefined) {
						const prev = steps[last[next]]!;
						const o = steps[last[next === 0 ? 1 : 0]]!;
						const lift = prev.t1 === Infinity || prev.t1 > t ? t : prev.t1;
						prev.t1 = Math.max(prev.t0 + DOWN_LEAST, lift);
						const set = Math.min(
							to,
							Math.max(
								rest,
								prev.t1 +
									takesTo(prev, spotFor(next, rest, rest + 400, "stand")),
							),
						);
						// (Where his move has it, if it has a stance of its own - or under
						// him, at its side: behind him as far as the other is out in front
						// braking, up to a stagger, so his weight is between them. A foot
						// left behind steps up after, to stay over his feet.)
						let at: Pt | undefined = ownAt(set)?.[next];
						if (!at) {
							at = spotFor(next, set, set + 400, "stand");
							const c = posAt(set);
							velAtTo(Math.max(from, set - 150));
							const vx = velX;
							const vy = velY;
							const p = Math.hypot(vx, vy);
							if (p > 0.1) {
								const ahead = ((o.x - c.x) * vx + (o.y - c.y) * vy) / p;
								const k = Math.min(Math.max(0, ahead), STAGGER * scale) / p;
								at = { x: at.x - vx * k, y: at.y - vy * k };
								const hard = brakedAt(set);
								if (hard > 0) {
									const on = ((at.x - c.x) * vx + (at.y - c.y) * vy) / p;
									const by =
										(Math.max(
											0,
											restAhead(next, rightAt(set, "stand"), vx / p, vy / p) -
												on,
										) *
											hard) /
										p;
									at = { x: at.x + vx * by, y: at.y + vy * by };
								}
							}
						}
						at = offPivot(
							next,
							keepSide(
								next,
								at,
								o,
								rightAt(set, "stand"),
								SIDE_LEAST * 2 * scale,
							),
							set,
						);
						// (Unless he is past it by then - pulled up out of a lunge: up off
						// it as he gets past it, to come in under him once he stands.)
						const out = outrun(o, Math.max(t, o.t0), trailOf(mode) * scale);
						o.t1 =
							out < set && !pinned(o.foot, out)
								? Math.max(o.t0 + DOWN_LEAST, out)
								: Infinity;
						const yaw = toeAt(set, "stand", next);
						const spot = ownAt(set)
							? { x: at.x, y: at.y, yaw }
							: roomed(next, at, prev.t1, set, Infinity, yaw);
						put({ foot: next, t0: set, t1: Infinity, ...spot });
						landed = set;
						next = next === 0 ? 1 : 0;
						t = set;
						return true;
					}
					return false;
				})
			) {
				continue;
			}
			const foot = next;
			// (The one he goes up off: see UP OFF A STEP.)
			const plants =
				ups && to - land >= OFF_LEAST && to - land <= offMost && !setOff;
			const under = plants ? ((to - land) * OFF_UNDER) / UNDER_RUN : down;
			let at =
				spot0 && spotLand === land && !plants
					? spot0
					: spotFor(foot, land, land + under, mode);
			// (Stood before the next would come: this one's his last going - out
			// in front of where he pulls up, a short stagger, out to its side.)
			// (Not if that is further out in front of him than such a step goes:
			// a long way yet to where he stops, he steps on toward it.)
			const stops = restBy(land, land + beat);
			apart(() => {
				if (stops !== undefined) {
					const c = posAt(stops);
					velAtTo(land);
					const vx = velX;
					const vy = velY;
					const p = Math.hypot(vx, vy);
					const rr = rightAt(stops, "stand");
					const stood = spreadOf(stops, "stand") / scale;
					const w =
						(stood + bracedAt(stops, stood)) * scale * (foot === 0 ? 1 : -1);
					const ahead = p > 0.1 ? (STAGGER * scale) / p : 0;
					let last = {
						x: c.x + vx * ahead + rr.x * w,
						y: c.y + vy * ahead + rr.y * w,
					};
					if (p > 0.1) {
						const on = ((last.x - c.x) * vx + (last.y - c.y) * vy) / p;
						const by =
							(restAhead(foot, rr, vx / p, vy / p) - on) * brakedAt(stops);
						if (by > 0) {
							last = { x: last.x + (vx / p) * by, y: last.y + (vy / p) * by };
						}
					}
					const c0 = posAt(land);
					if (
						Math.hypot(last.x - c0.x, last.y - c0.y) <=
						STAGGER_REACH * scale
					) {
						at = last;
					}
				}
			});
			// (However it came to be put there, no further out from under him
			// than he reaches - only then kept to its own side of the other.)
			at = within(at, land);
			const o = steps[last[foot === 0 ? 1 : 0]]!;
			const yaw = landYaw(
				pairYaw(foot, toeAt(land + down / 2, mode, foot), o),
				land,
				foot,
			);
			apart(() => {
				if (mode !== "run") {
					// Never across the other foot, stepping any way but running: kept
					// to its own side of it - along the way he goes, and under his
					// hips as they will be over the two of them. (Not the other
					// stepping instead, out first for this one to close: the one
					// just down straight back up, and the one it stepped round left
					// down behind him.)
					const apart = mode === "slide" ? SLIDE_LEAST : SIDE_LEAST;
					const least =
						(apart + (BALL_LEAST - apart) * onBallAt(land)) *
						(1 - BACK_IN * backing(land)) *
						scale;
					// (The other already up off the floor again as this one comes
					// down - a quick slide - it is on ahead with him by then: beside
					// where it has got to, not the spot it left behind.)
					let by: Pt = o;
					if (o.t1 < land) {
						const on = land + (mode === "slide" ? 2 * even - own : even);
						const to1 = spotFor(o.foot, on, on + downOther, mode);
						const u = clamp01((land - o.t1) / Math.max(1, on - o.t1));
						const e = u * u * (3 - 2 * u);
						by = { x: o.x + (to1.x - o.x) * e, y: o.y + (to1.y - o.y) * e };
					}
					for (const rr of [rightAt(land, mode), legsRight(foot, yaw, o)]) {
						// (How far on ahead of the other it is, the way his legs go.)
						const on = (at.x - by.x) * rr.y - (at.y - by.y) * rr.x;
						at = keepSide(
							foot,
							at,
							by,
							rr,
							mode === "walk"
								? Math.max(
										-PAST_MOST * scale,
										least - PAST_OF * Math.max(0, on - PAST_FROM * scale),
									)
								: least,
						);
					}
					// (But not so far out from under him, sliding or backing off as he
					// turns, that his hips drop to get to it.)
					if (mode === "slide" || mode === "back") {
						at = within(at, land, SIDE_REACH * scale);
					}
				}
			});
			at = offPivot(foot, at, land);
			// (The first step he takes with it: off again on it, or planted
			// where he can stay over it - see HE GATHERS IT ON HIS STEPS.)
			let first = false;
			for (let k = 0; k < held.length; k++) {
				const h = held[k]!;
				if (
					h.length !== 5 ||
					h[3] < GATHER_LANDS ||
					lands[k]! > 0 ||
					land <= h[2] ||
					land >= Math.min(setAt[k]!, goneBy(k))
				) {
					continue;
				}
				goes[k] =
					goesFrom(k, land, strideOf(mode, land, beat)) &&
					!(
						stopsWith(k) &&
						holdsOver(
							plantAt(at, land, goneBy(k), risesWith(k)),
							PLANT_MOST,
							risesWith(k),
							scale,
						)
					);
				decided[k] = true;
				first = true;
				if (goes[k]) {
					// (Counted on past where he would have been set.)
					setAt[k] = h[1];
				}
			}
			const prev = steps[last[foot]]!;
			// (Up as long before it comes down again as it takes.)
			const lift = upFrom(
				prev,
				Math.max(
					soonest,
					Math.min(
						setOff || prev.t1 === Infinity ? t : prev.t1,
						land - Math.max(swingLeast, takesTo(prev, at)),
					),
				),
			);
			land = Math.max(land, lift + swingLeast);
			if (land >= to) {
				// Going up off both feet before it would come down (a jump shot
				// off a walk): down set beside the other first, a quicker step,
				// if there is a step's time - not left out behind him to jump
				// off, wide, that leg straight through his dip. (Otherwise, as
				// any stretch ends between two steps, see `beyond`.)
				const set = to - UP_SET;
				const quick = Math.max(
					prev.t0 + DOWN_LEAST,
					Math.min(lift, set - swingLeast),
				);
				if (x.up && quick + swingLeast <= set) {
					const spot = offPivot(
						foot,
						keepSide(
							foot,
							within(
								ownAt(set)?.[foot] ?? spotFor(foot, set, set + 400, "stand"),
								set,
							),
							o,
							rightAt(set, "stand"),
							SIDE_LEAST * 2 * scale,
						),
						set,
					);
					prev.t1 = quick;
					o.t1 = Infinity;
					put({
						foot,
						t0: set,
						t1: Infinity,
						x: spot.x,
						y: spot.y,
						yaw: toeAt(set, "stand", foot),
					});
					landed = set;
				} else {
					const at0 = beyond(
						foot,
						prev,
						Number.isFinite(prev.t1) ? lift : Infinity,
						land,
						mode,
						down,
					);
					beyond(o.foot, o, o.t1, at0 + beat, mode, downOther);
				}
				t = to;
				break;
			}
			prev.t1 = lift;
			const spot = first
				? { x: at.x, y: at.y, yaw }
				: roomed(foot, at, lift, land, land + down, yaw);
			put({
				foot,
				t0: land,
				t1: plants
					? Infinity
					: Math.min(land + down, outrun(spot, land, trail)),
				...spot,
			});
			landed = land;
			next = foot === 0 ? 1 : 0;
			t = land;
			if (plants) {
				beyond(o.foot, o, o.t1, land + beat, mode, downOther);
				t = to;
				break;
			}
		}
	};
	return { steps, feet, through, done: () => done };
};
