import { ballSpot } from "./crewSense.ts";
import type { CourtTimeline } from "./director.ts";
import { type BallState, floorSpotOf, type PlayerState } from "./evaluate.ts";
import { COURT_H, COURT_W } from "./geometry.ts";
import { type AnimName, bounceAt } from "./poses.ts";

// THE GAME RUN THROUGH FAR FASTER THAN ANYBODY COULD FOLLOW (what a reel leaves
// out: see between.ts). A frame there is a second or two of the game on from the
// last. Worked out as at any other speed - every step, every arm off every man,
// each frame's all afresh - it was 20 ms and more of a phone's thread a frame,
// for a pose nobody sees; and each man somewhere else altogether every frame, a
// flicker. So of each man only where he goes: his way over the floor, evened
// out over the frames either side - and he runs it on the picture's own clock.

// What of the game a frame evens out: this many frames of it.
const FRAMES_OVER = 2.4;
const FRAME_MS = 1000 / 60;
// (Looked at this many times over that.)
const LOOKS = 7;
// One stride on the picture's clock (ms).
const STRIDE_MS = 320;
// Going at least this fast (ft/s, the game's), he runs; less, he stands.
const RUNS_FROM = 2.5;
// The ball beside whoever has it: this far in front of him (feet), bouncing as
// high as this, so often (screen ms).
const BALL_OUT = 1.6;
const BALL_UP = 2.6;
const BALL_LOW = 0.4;
const BOUNCE_MS = 260;

type Look = { rate: number; wall: number };
// Where `spot` is, evened out over `over` ms round t: there, and how it goes
// over that (ft/s).
const evened = (
	spot: (t: number) => { x: number; y: number } | undefined,
	t: number,
	over: number,
): { x: number; y: number; vx: number; vy: number } | undefined => {
	let x = 0;
	let y = 0;
	let n = 0;
	let sx = 0;
	let sy = 0;
	let ss = 0;
	for (let i = 0; i < LOOKS; i++) {
		const u = i / (LOOKS - 1) - 0.5;
		const p = spot(t + u * over);
		if (!p) {
			continue;
		}
		// (Those nearest it the most.)
		const w = 1 - 1.6 * Math.abs(u);
		x += p.x * w;
		y += p.y * w;
		n += w;
		sx += u * p.x;
		sy += u * p.y;
		ss += u * u;
	}
	if (n <= 0) {
		return undefined;
	}
	const s = ss > 0 ? 1000 / (ss * over) : 0;
	return { x: x / n, y: y / n, vx: sx * s, vy: sy * s };
};

export const lapseAt = (
	tl: CourtTimeline,
	t: number,
	men: { pid: number }[],
	{ rate, wall }: Look,
): { players: PlayerState[]; ball: BallState } => {
	const over = rate * FRAME_MS * FRAMES_OVER;
	const at = evened((x) => ballSpot(tl, x), t, over)!;
	const players: PlayerState[] = [];
	for (const { pid } of men) {
		const tr = tl.tracks.get(pid);
		// (On the floor at t itself: off it either side, not looked at there.)
		const p =
			tr && floorSpotOf(tr, t)
				? evened((x) => floorSpotOf(tr, x), t, over)
				: undefined;
		if (!p) {
			continue;
		}
		const runs = Math.hypot(p.vx, p.vy) > RUNS_FROM;
		const phase = (((wall / STRIDE_MS + pid * 0.618034) % 1) + 1) % 1;
		const anim: AnimName = runs ? "run" : "easy";
		players.push({
			pid,
			team: tr!.team,
			shown: true,
			x: p.x,
			y: p.y,
			z: runs ? bounceAt("run", phase) : 0,
			yaw: runs ? Math.atan2(p.vy, p.vx) : Math.atan2(at.y - p.y, at.x - p.x),
			anim,
			phase: runs ? phase : 0,
			moving: runs,
		});
	}
	const beat = Math.abs(Math.sin((Math.PI * wall) / BOUNCE_MS));
	const v = Math.hypot(at.vx, at.vy) || 1;
	return {
		players,
		ball: {
			x: at.x + (at.vx / v) * BALL_OUT,
			y: at.y + (at.vy / v) * BALL_OUT,
			z: BALL_LOW + BALL_UP * beat,
		},
	};
};

// THOSE WORKING IT, run through: the officials up and down with the ball, each
// about where his place is - on past the baseline ahead of it, out behind it,
// across from it -, never where each step of theirs would have him (seconds of
// the game's worked out for every frame). Eased there from where they were, and
// over to where they are as it ends (`lands`: worked out by then). Everybody
// else as he was.
const REF_EASE_MS = 60;
const REF_RUNS = 6;
type Spot = { x: number; y: number };
const refSpots = (ball: Spot): Spot[] => {
	// (Which end it is at, all the way over as it is past the middle.)
	const end = Math.tanh((ball.x - COURT_W / 2) / 12);
	return [
		{ x: COURT_W / 2 + end * (COURT_W / 2 + 2), y: 14 },
		{ x: ball.x - end * 22, y: COURT_H - 6 },
		{ x: COURT_W / 2 + end * 24, y: 3 },
	];
};
export const lapseCrew = (
	was: PlayerState[],
	isRef: (pid: number) => boolean,
	ball: Spot,
	ms: number,
	wall: number,
	lands?: PlayerState[],
): PlayerState[] => {
	const spots = refSpots(ball);
	const k = 1 - Math.exp(-ms / REF_EASE_MS);
	let i = 0;
	return was.map((st) => {
		if (!isRef(st.pid)) {
			return st;
		}
		const to = lands?.find((x) => x.pid === st.pid) ?? spots[i++ % 3]!;
		const dx = (to.x - st.x) * k;
		const dy = (to.y - st.y) * k;
		// (Feet a second, as seen.)
		const runs = ms > 0 ? Math.hypot(dx, dy) / (ms / 1000) > REF_RUNS : false;
		const still = ms <= 0;
		const phase = (((wall / STRIDE_MS + st.pid * 0.618034) % 1) + 1) % 1;
		return still
			? st
			: {
					pid: st.pid,
					team: st.team,
					shown: st.shown,
					x: st.x + dx,
					y: st.y + dy,
					z: runs ? bounceAt("run", phase) : 0,
					yaw: runs ? Math.atan2(dy, dx) : st.yaw,
					anim: runs ? "run" : "easy",
					phase: runs ? phase : 0,
					moving: runs,
				};
	});
};
