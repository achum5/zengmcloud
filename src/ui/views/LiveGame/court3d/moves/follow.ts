// WHAT A SHOOTER DOES WITH HIS ARMS once it is gone: his shooting hand left
// up there after it, and maybe the other with it, till he has a reason to
// bring them down - it has got to the rim and he has seen where it goes, he
// is off running, he has something else to do, or the ball is coming to him.
// Not as long as the picture of his shot goes on, which was a fifth of a
// second for a man who pushes it and the same second for everybody else.
// (Men on film: up seven tenths of a second to a second and a half, some with
// both hands and some with the one, and down as they turn to go.)
//
// Plain numbers in and out: nothing here knows the game (see evaluate.ts
// followOf), and nothing in it is staged - only how he is drawn.
import type { Pose } from "../poses.ts";

export type Shot = {
	// Gone from his hand, down on the floor again, and at the rim (ms).
	release: number;
	landed: number;
	rim: number;
	// Off at a run, on to something else, or his hands wanted for the ball
	// (ms: Infinity, none of it).
	runs: number;
	busy: number;
	ball: number;
	// It goes in; and he shot it falling away.
	made: boolean;
	falling: boolean;
	// His own way of it (0 to 1): how long he looks at it, and whether his
	// other hand stays up there too; and this shot's (0 to 1).
	own: number;
	both: number;
	draw: number;
	// How the picture of his shot has his arms as it goes (see poses.ts), and
	// how long after it goes his wrist is through (ms).
	arms: Arms;
	through: number;
	// A real man's shot, all of it off film, his follow-through and his other hand
	// coming down too (see jumpers.ts): only what is after that is worked out here.
	filmed: boolean;
	// At the line: both his hands left up there after it, his feet where they are.
	line?: boolean;
};
type Arms = Pick<
	Pose,
	| "shN"
	| "elN"
	| "abN"
	| "wrN"
	| "elbowN"
	| "shF"
	| "elF"
	| "abF"
	| "wrF"
	| "elbowF"
	| "tuck"
	| "girdle"
>;
export type Follow = {
	arms: Arms;
	from: number;
	full: number;
	// Each hand starts down, and is down (ms): his shooting hand, his other.
	shoots: readonly [number, number];
	guides: readonly [number, number];
	// How much of his arms it has at the most (0 to 1).
	most: number;
	// How fast they sink while they are up there (degrees a second).
	sinks: number;
	// (A shot's: his shooting arm his own from as it is gone till it is down, however
	// much of the rest of him has gone on by then. A pass's is not.)
	own?: number;
	// (And his other hand too, left up there with it.)
	both?: true;
};

// He has seen enough of where it goes this long after it is at the rim (ms -
// before it is there, some of them), and this much later a man who likes to
// look at it - more again if it went in.
const SEEN = -260;
const LOOKS = 680;
const GOOD = 160;
// Up no longer than this after he is down (ms), whatever it does; nor, falling
// away, his other arm out for his balance before that, than this.
const LONGEST = 1500;
const FALLING = [250, 800] as const;
// Up at least this long after it goes (ms).
const LEAST = 420;
// Down over this long (ms): off at a run, or in his own time.
const QUICK = 330;
const EASY = 540;
// One in so many keep both up (a share); the other hand of the rest comes
// down as he does, this long before or after he lands (ms).
const BOTH = 0.45;
const OFF_LAND = [-90, 200] as const;
// Up there it sinks a little (degrees a second), his wrist easing.
const SINKS = 15;
const WRIST_EASES = 0.35;
// His elbow gives first as it comes down (degrees, half way).
const FOLDS = 42;
// His arm is up still, raised this far (degrees from hanging).
const STILL_UP = 100;

const smooth = (x: number): number => {
	const u = x < 0 ? 0 : x > 1 ? 1 : x;
	return u * u * (3 - 2 * u);
};
const mix = (a: number, b: number, w: number): number => a + (b - a) * w;

export const followFor = (s: Shot): Follow => {
	const looks =
		s.rim + SEEN + LOOKS * (0.65 * s.own + 0.35 * s.draw) + (s.made ? GOOD : 0);
	const most =
		s.landed +
		(s.falling ? mix(...FALLING, 0.6 * s.own + 0.4 * s.draw) : LONGEST);
	const called = Math.min(s.runs, s.busy, s.ball);
	const down = Math.max(s.release + LEAST, Math.min(looks, most, called));
	// (Wanted for something, they are there for it.)
	const over = called <= down ? QUICK : mix(QUICK, EASY, 0.4 + 0.6 * s.own);
	const both = s.line || (s.both < BOTH && !s.falling && !s.filmed);
	const off = both
		? // (Not the two of them together as one: one goes, then the other.)
			down + (s.draw < 0.5 ? -170 : 110) * (called <= down ? 0.4 : 1)
		: Math.min(down, s.landed + mix(...OFF_LAND, s.draw));
	return {
		arms: s.arms,
		from: s.release + s.through * (s.filmed ? 0.8 : 0.5),
		full: s.release + s.through,
		// (Down in what the film has of it, it is not put up again.)
		shoots: s.filmed && s.arms.shN < STILL_UP ? [0, 0] : [down, down + over],
		most: 1,
		sinks: SINKS,
		own: s.release,
		...(both ? { both } : {}),
		guides:
			s.filmed && !s.line
				? [0, 0]
				: [
						Math.max(off, s.release + s.through),
						off + over * (both ? 1 : 1.15),
					],
	};
};

// A PASS GONE, his hands left out after it: hardly at all off a flip to a man
// next to him, all of the way and a good while after one thrown hard across
// the floor - and in again at once if he is off after it.
export type Thrown = {
	// Gone from his hands, and how long it goes for (ms); how far (feet).
	release: number;
	far: number;
	// How fast he goes as it leaves him (feet a second); on to something
	// else, or his hands wanted for the ball (ms: Infinity, none of it).
	pace: number;
	busy: number;
	ball: number;
	own: number;
	draw: number;
	arms: Arms;
	through: number;
};
const NEXT_TO = 7;
const ACROSS = 28;
const OUT_FOR = [40, 330] as const;
const IN_OVER = [230, 400] as const;
export const thrownFor = (p: Thrown): Follow => {
	const k = Math.max(0, Math.min(1, (p.far - NEXT_TO) / (ACROSS - NEXT_TO)));
	const full = p.release + p.through;
	const going = 1 - 0.6 * smooth((p.pace - 4) / 10);
	const down = Math.min(
		full +
			mix(...OUT_FOR, 0.75 * k + 0.25 * p.draw) * going * (0.75 + 0.5 * p.own),
		Math.max(full, Math.min(p.busy, p.ball)),
	);
	const over = mix(...IN_OVER, 0.5 * k + 0.5 * p.own) * (0.7 + 0.3 * going);
	return {
		arms: p.arms,
		// (From as it goes, his arms on out after it - half way through that,
		// they had started down.)
		from: p.release,
		full,
		// (The hand he throws it with last.)
		shoots: [down, down + over],
		guides: [Math.max(full, down - 60 * p.draw), down + over * 0.9],
		most: 0.5 + 0.5 * k,
		sinks: 40,
	};
};

// His arms at t: where each is and how much of it is this (0 to 1) - his
// shooting arm (N) and his other (F), as a right-hander's (see `left`).
// (`holds`: how much of his shooting arm is his shot's still, 0 to 1, and not the rest
// of what he does - as he lands, his legs going on at once, it stays up there.)
export type Following = Arms & {
	wN: number;
	wF: number;
	holds: number;
	// (And of his other arm, left up with it.)
	other: number;
	// (His elbows given as they come down, degrees: see wholly.)
	gives: number;
	givesF: number;
	left?: true;
};
export const followAt = (f: Follow, t: number): Following | undefined => {
	if (
		t <= Math.min(f.from, f.own ?? Infinity) ||
		t >= Math.max(f.shoots[1], f.guides[1])
	) {
		return undefined;
	}
	const up = f.most * smooth((t - f.from) / (f.full - f.from));
	const n = (t - f.shoots[0]) / (f.shoots[1] - f.shoots[0]);
	const o = (t - f.guides[0]) / (f.guides[1] - f.guides[0]);
	const wN = up * (1 - smooth(n));
	const wF = up * (1 - smooth(o));
	const held = Math.max(0, t - f.full) / 1000;
	const a = f.arms;
	const gives = FOLDS * smooth(n * 2);
	const givesF = FOLDS * smooth(o * 2);
	return {
		shN: a.shN - f.sinks * held,
		elN: a.elN + f.sinks * 0.6 * held + gives,
		abN: a.abN,
		wrN: a.wrN * (1 - WRIST_EASES * smooth(held)),
		elbowN: a.elbowN,
		shF: a.shF - f.sinks * 1.3 * held,
		elF: a.elF + f.sinks * 1.8 * held + givesF,
		abF: a.abF,
		wrF: a.wrF,
		elbowF: a.elbowF,
		tuck: a.tuck,
		girdle: a.girdle,
		wN,
		wF,
		gives,
		givesF,
		holds: f.own === undefined ? 0 : 1 - smooth(n),
		other: f.own !== undefined && f.both ? 1 - smooth(o) : 0,
	};
};

// On him, over whatever else his arms are doing.
export const followed = (q: Pose, f: Following): Pose => {
	const [n, o] = f.left ? (["F", "N"] as const) : (["N", "F"] as const);
	const out = { ...q };
	for (const [arm, w, sh, el, ab, wr, elbow] of [
		[n, f.wN, f.shN, f.elN, f.abN, f.wrN, f.elbowN],
		[o, f.wF, f.shF, f.elF, f.abF, f.wrF, f.elbowF],
	] as const) {
		if (w <= 0) {
			continue;
		}
		out[`sh${arm}`] = mix(q[`sh${arm}`], sh, w);
		out[`el${arm}`] = mix(q[`el${arm}`], el, w);
		out[`ab${arm}`] = mix(q[`ab${arm}`], ab, w);
		out[`wr${arm}`] = mix(q[`wr${arm}`], wr, w);
		out[`elbow${arm}`] = mix(q[`elbow${arm}`], elbow, w);
		out[`onHip${arm}`] = mix(q[`onHip${arm}`], 0, w);
		out[`onKnee${arm}`] = mix(q[`onKnee${arm}`], 0, w);
		out[`fold${arm}`] = mix(q[`fold${arm}`], 0, w);
	}
	const up = Math.max(f.wN, f.wF);
	out.tuck = mix(q.tuck, f.tuck, up);
	// (His shoulder up with it as far as his shot had it, not dropped in a frame.)
	out.girdle = mix(q.girdle, f.girdle, up);
	return out;
};

// Moving by himself again as it comes down (`moved` of him, 0 to 1), his arm goes over
// from where his shot left it into where he has it then: not let down on its own as well,
// folded up over his face on the way.
export const wholly = (f: Following, moved: number): Following => ({
	...f,
	...(f.holds > 0
		? { wN: f.wN + (1 - f.wN) * moved, elN: f.elN - f.gives * moved }
		: {}),
	...(f.other > 0
		? { wF: f.wF + (1 - f.wF) * moved, elF: f.elF - f.givesF * moved }
		: {}),
});
