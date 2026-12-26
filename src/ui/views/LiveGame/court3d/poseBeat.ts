// HOW OFTEN EVERYBODY IN A GAME IS WORKED OUT, on a phone and with several
// games up at once.
//
// Most of the page's work on a frame is everybody in it: where each man is
// and what he is at (see evaluate.ts), then his body posed for the card (see
// gpu/men.ts). The card can draw several games at once; the page's thread has
// 16 ms for all of them, and one game alone takes a phone half of that. A
// second one's the same again, however small its picture.
//
// So with several up, each game's men are worked out every other frame, a
// frame ahead of the one shown, and shown between the two they are on their
// way between: half way over on the one frame, there on the next. The games
// take turns, so each frame has one game's men in it, not two. All the rest -
// the camera, the ball's place, the clocks, the picture itself - is every
// frame's, as ever: the game moves at 60 frames a second, on half the work.
//
// And one game on a phone the same, the two halves of the work on a frame
// each: where everybody is and what he is at on the one, their bodies posed
// for the card on the next (`apart`). Every frame has half of what it had, and
// what a phone doesn't spend here it has for its card, and its battery. What
// is shown between two moments a thirtieth of a second apart is within a pixel
// or so of what working it out would have shown (see poseBeat.test.ts, and
// APART_STEP_MS): the ball alone has corners in its path in that time, where
// it is bounced or knocked, and is worked out itself (see scene.ts
// ballAlone).
//
// (A computer's games: only once all of them take more of its thread than
// there is.)
import type { BallState, PlayerState } from "./evaluate.ts";
import type { Quat } from "./physics.ts";
import { logLine } from "./runLog.ts";
import type { BenchMan, Moment } from "./scene.ts";

// THE TURNS.
export const SEVERAL_EVERY = 2;
export const APART_EVERY = 2;
// (Frames typically further on from each other than this, ms of the game - it
// is run through quick, or the screen shows half as many: each worked out.)
const APART_STEP_MS = 25;
const STEP_USUAL = 0.1;
const STEP_BACK = 0.5;
// (Frames a few ms apart are the same one: see courtFrames.ts `ahead`, whose
// frame is told a little before it is due.)
const SAME_FRAME_MS = 6;
// (A game that has not asked for this long is not being drawn.)
const GONE_MS = 500;
// On a computer: all the games' work on a frame, typically, past which they
// take turns (ms) - and how many frames that is told by.
const BUSY_MS = 9;
const BUSY_FRAMES = 60;

// (`did`: its work on the frame before.)
type Game = { at: number; did: number };
const games: Game[] = [];
let frame = 0;
let frameAt = -Infinity;
let up = 1;
// (All the games' work on the frame so far; typically; over how many.)
let work = 0;
let last = 0;
let typical = 0;
let frames = 0;
let busy = false;
const frameOf = (now: number) => {
	if (Math.abs(now - frameAt) <= SAME_FRAME_MS) {
		return;
	}
	frameAt = now;
	frame += 1;
	const here = games.filter((g) => Math.abs(now - g.at) < GONE_MS).length;
	if (here !== up) {
		// (Another number of them: how busy the page is found out again.)
		if (here > 1 || up > 1) {
			logLine(`${here} 3D game${here === 1 ? "" : "s"} drawn on the page now`);
		}
		up = here;
		busy = false;
		typical = 0;
		frames = 0;
	} else if (work > 0) {
		frames += 1;
		typical += (work - typical) / Math.min(frames, BUSY_FRAMES);
		if (!busy && up > 1 && frames >= BUSY_FRAMES && typical > BUSY_MS) {
			busy = true;
			logLine(
				`${up} 3D games ${typical.toFixed(1)} ms of the page a frame: their men worked out in turns`,
			);
		}
	}
	last = work;
	work = 0;
};

export type PoseBeat = {
	// How many frames from one of this game's moments worked out to the next
	// (1: each of them) - as of the frame at `now` - and whether this frame
	// is one it is worked out on.
	// (`apart`: it has the page to itself - see above.)
	at: (now: number) => { every: number; turn: boolean; apart: boolean };
	// (The page's work on its frame, ms - and the other games' on the frame
	// before.)
	worked: (ms: number) => void;
	others: () => number;
	leave: () => void;
};
export const joinPoseBeat = (phone: boolean): PoseBeat => {
	const game: Game = { at: -Infinity, did: 0 };
	games.push(game);
	return {
		at: (now) => {
			game.at = now;
			frameOf(now);
			const apart = up <= 1 && phone;
			const every = apart
				? APART_EVERY
				: up > 1 && (phone || busy)
					? SEVERAL_EVERY
					: 1;
			const i = games.filter((g) => Math.abs(now - g.at) < GONE_MS);
			return { every, turn: (frame + i.indexOf(game)) % every === 0, apart };
		},
		worked: (ms) => {
			work += ms;
			game.did = ms;
		},
		others: () => (up > 1 ? Math.max(0, last - game.did) : 0),
		leave: () => {
			const i = games.indexOf(game);
			if (i >= 0) {
				games.splice(i, 1);
			}
		},
	};
};
// How many 3D games are being drawn on this page now.
export const gamesDrawn = (): number => {
	const now = performance.now();
	return games.filter((g) => Math.abs(now - g.at) < GONE_MS).length;
};

// BETWEEN TWO MOMENTS.
// Everybody there at a moment, worked out: `n`, the how manyeth. (`works`:
// what else goes with those working the game - see crew.ts crewAt.)
export type Worked<W> = {
	at: number;
	n: number;
	moment: Moment;
	works: W;
	crew: PlayerState[];
	bench?: BenchMan[];
	// (The ball itself at a moment between - see scene.ts ballAlone; none: on its
	// way as everybody is.)
	ballAlone?: (t: number) => BallState | undefined;
};
// The moment shown, on the way from one worked out to the next: how far
// (`part`: 0 to 1 - there), and which it is on its way to.
export type Between<W> = Omit<Worked<W>, "at"> & { part: number };

// (Past the moment they are on their way to by up to this share of a frame -
// the screen's frames never quite evenly spaced -, kept there; further, the
// next worked out, whoever's turn it is. And one frame further on from the
// last than this, nothing to be on the way from.)
const PAST = 0.75;
// (Of two worked out `apart`, there already: up to this share of a frame past
// the one they were on their way to.)
const THERE = 0.25;
const STEP_MOST_MS = 150;
export type Shown<W> = {
	// The moment to show at `at`, `step` on from the one shown before (ms of
	// the game; 0: held there) - each `every` frames worked out, on its
	// `turn`. (`cold`: cut to, nothing before it to be on the way from.)
	show: (
		at: number,
		step: number,
		// (`far`: run through, a second or two of the game a frame - see lapse.ts.
		// Everybody still on his way, however far.)
		how: {
			every: number;
			turn: boolean;
			cold: boolean;
			apart?: boolean;
			far?: boolean;
		},
		work: (at: number) => Omit<Worked<W>, "at" | "n">,
	) => Between<W>;
	forget: () => void;
};
export const makeShown = <W>(): Shown<W> => {
	let was: Worked<W> | undefined;
	let next: Worked<W> | undefined;
	// (`apart`: the one after next, worked out on the frame `next` is shown,
	// its bodies posed on the one after that.)
	let soon: Worked<W> | undefined;
	let usual = 0;
	let n = 0;
	return {
		show: (at, step, { every, turn, cold, apart, far }, work) => {
			const make = (to: number): Worked<W> => {
				n += 1;
				return { at: to, n, ...work(to) };
			};
			if (cold || step <= 0 || (!far && step > STEP_MOST_MS)) {
				usual = 0;
			} else if (far) {
				// (Faster and faster, or slower.)
				usual = step;
			} else {
				// (Back to real time from run through quick at once; a frame come
				// late, still the time it was.)
				usual +=
					(step - usual) *
					(usual === 0 ? 1 : step < usual ? STEP_BACK : STEP_USUAL);
			}
			if (
				every <= 1 ||
				(apart && !far && usual > APART_STEP_MS) ||
				cold ||
				step <= 0 ||
				(!far && step > STEP_MOST_MS) ||
				!next ||
				at < (was ?? next).at
			) {
				was = undefined;
				soon = undefined;
				next = make(at);
			} else if (apart) {
				const near = usual * THERE;
				if (soon && at > next.at + near) {
					was = next;
					next = soon;
					soon = undefined;
				}
				if (at > next.at + near) {
					// (None ready: the first after a cut, or a frame come late.)
					was = next;
					next = make(at + usual);
					soon = undefined;
				} else if (!soon && at + usual > next.at + near) {
					// (Past it by the next frame: for the one after that, as the
					// screen's frames are now.)
					soon = make(at + usual * every);
				}
			} else if (turn || at - next.at > step * PAST) {
				was = next;
				next = make(at + step * (every - 1));
			}
			const part = was
				? Math.min(1, Math.max(0, (at - was.at) / (next.at - was.at || 1)))
				: 1;
			return was && part < 1
				? between(was, next, part, at, far ? FAR_FT : JUMP_FT)
				: { ...next, moment: { ...next.moment, t: at }, part: 1 };
		},
		forget: () => {
			was = undefined;
			next = undefined;
			soon = undefined;
			usual = 0;
		},
	};
};

// (Further than anybody goes in a frame or two: put there, not on his way.)
const JUMP_FT = 4;
// (Run through: only a man come on for another is.)
const FAR_FT = 60;
const TURN = 2 * Math.PI;
const lerp = (a: number, b: number, k: number) => a + (b - a) * k;
export const turnBetween = (a: number, b: number, k: number): number => {
	const d = b - a;
	return a + (d - Math.round(d / TURN) * TURN) * k;
};
// A man on his way: where he is - all the rest of him, what he is on his way
// to (`next`: that itself, what his body is posed as - see gpu/scene.ts).
const manBetween = (
	a: PlayerState | undefined,
	b: PlayerState,
	k: number,
	jump: number,
): PlayerState => {
	if (
		!a ||
		Math.abs(a.x - b.x) > jump ||
		Math.abs(a.y - b.y) > jump ||
		(a.x === b.x && a.y === b.y && a.z === b.z && a.yaw === b.yaw)
	) {
		return b;
	}
	return {
		...b,
		x: lerp(a.x, b.x, k),
		y: lerp(a.y, b.y, k),
		z: lerp(a.z, b.z, k),
		yaw: turnBetween(a.yaw, b.yaw, k),
		next: b,
	};
};
const menBetween = (
	a: readonly PlayerState[],
	b: readonly PlayerState[],
	k: number,
	jump: number,
): PlayerState[] =>
	b.map((st, i) =>
		manBetween(
			a[i]?.pid === st.pid ? a[i] : a.find((q) => q.pid === st.pid),
			st,
			k,
			jump,
		),
	);
const quatBetween = (a: Quat, b: Quat, k: number): Quat => {
	const s = a[0] * b[0] + a[1] * b[1] + a[2] * b[2] + a[3] * b[3] < 0 ? -1 : 1;
	const q = a.map((x, i) => lerp(x, s * b[i]!, k)) as unknown as Quat;
	const l = Math.hypot(...q) || 1;
	return q.map((x) => x / l) as unknown as Quat;
};
const ballBetween = (
	a: BallState,
	b: BallState,
	k: number,
	jump: number,
): BallState => {
	if (Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z) > 2 * jump) {
		return b;
	}
	return {
		...b,
		x: lerp(a.x, b.x, k),
		y: lerp(a.y, b.y, k),
		z: lerp(a.z, b.z, k),
		...(a.roll !== undefined && b.roll !== undefined && a.holder === b.holder
			? { roll: lerp(a.roll, b.roll, k) }
			: {}),
		...(a.turn && b.turn ? { turn: quatBetween(a.turn, b.turn, k) } : {}),
	};
};
// (Out of whoever it goes by, as far as it is moved out of him either side: see
// ballApart.ts.)
const offBetween = (
	a: BallState,
	b: BallState,
	k: number,
	at: BallState | undefined,
): BallState | undefined => {
	if (!at || (!a.off && !b.off)) {
		return at;
	}
	const off = {
		x: lerp(a.off?.x ?? 0, b.off?.x ?? 0, k),
		y: lerp(a.off?.y ?? 0, b.off?.y ?? 0, k),
		z: lerp(a.off?.z ?? 0, b.off?.z ?? 0, k),
	};
	return { ...at, x: at.x + off.x, y: at.y + off.y, z: at.z + off.z, off };
};
const between = <W>(
	a: Worked<W>,
	b: Worked<W>,
	k: number,
	t: number,
	jump: number,
): Between<W> => ({
	n: b.n,
	part: k,
	works: b.works,
	moment: {
		...b.moment,
		t,
		players: menBetween(a.moment.players, b.moment.players, k, jump),
		ball:
			offBetween(a.moment.ball, b.moment.ball, k, b.ballAlone?.(t)) ??
			ballBetween(a.moment.ball, b.moment.ball, k, jump),
	},
	crew: menBetween(a.crew, b.crew, k, jump),
	...(b.bench
		? {
				bench: b.bench.map((man) => {
					const from = a.bench?.find((q) => q.st.pid === man.st.pid)?.st;
					const st = manBetween(from, man.st, k, jump);
					return st === man.st ? man : { ...man, st };
				}),
			}
		: {}),
});
