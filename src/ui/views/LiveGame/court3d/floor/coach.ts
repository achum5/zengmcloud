// THE TEST FLOOR: the coach. The engine has already said how the possession
// ends (who shoots, what shot, when, in or out, who passed it to him). The
// coach turns that into each man's part in the play - what the man with
// the ball looks for, whether the screener rolls or pops, who cuts - and
// picks the tempo by playing it through dry first, so the shot comes when
// the engine says without anybody being dragged to it.

import { play, setUp, type Start, type TapeFrame } from "./floor.ts";
import {
	ARC,
	man,
	type Man,
	outsideArc,
	type Plan,
	type Result,
	type World,
} from "./world.ts";

// The dry runs aim the shot this much (s) before it has to go, so he is
// there a beat early rather than late (a man a step short of his shot has
// to take it from there); the last of it he takes in his own time.
const LEAD = 0.3;
// How many dry runs at most to pin the tempo down, and how near the aim
// is near enough (s).
const TRIES = 5;
const CLOSE = 0.2;
// How often, with nothing in it for the screener, there is no screen: the
// man with it takes his own man on (real teams run a ball screen on only a
// part of their possessions).
const ISO = 0.45;
const DEEP = 22;
// A swing first only with this long to the shot (s), and this much to
// spare with it.
const SWING_LEAST = 4.5;
const SWING_SPARE = 0.2;

export const makePlan = (
	w: World,
	r: Result,
	goAt: number,
	swing?: Plan["swing"],
): Plan => {
	const H = w.men.find((m) => m.role === "handler")!;
	const S = w.men.find((m) => m.role === "screener")!;
	const sh = man(w, r.shooter);
	const short = r.kind === "rim" || r.kind === "post";
	// (The ball already in deep - inside 22 ft: no screen to come out for.)
	const deep = Math.hypot(H.pos.x - w.rim.x, H.pos.y - w.rim.y) < DEEP;
	// The ball's way to him: from the man with it, through the man who gives
	// it to him when that is somebody else.
	const chain =
		sh === H
			? [H.pid]
			: r.ast !== undefined && r.ast !== H.pid && r.ast !== sh.pid
				? [H.pid, r.ast, sh.pid]
				: [H.pid, sh.pid];
	const read: Plan["read"] =
		sh !== H
			? "pass"
			: r.kind === "three"
				? "pull3"
				: r.kind === "mid"
					? "pull"
					: r.kind === "rim"
						? "drive"
						: "float";
	// A man off the ball gets it where he shoots it: the game's spot his
	// spot. (Else a three for a man sat down low: he lifts to the corner
	// first.)
	if (sh.role === "spacer" && r.at) {
		sh.mind.home = { ...r.at };
	} else if (sh.role === "spacer" && r.kind === "three") {
		liftOut(w, sh);
	}
	return {
		result: r,
		read,
		// (The screener rolls, unless it is his jumper; with nothing coming
		// to him, he pops about half the time - out of the lane for the
		// drive.)
		screen:
			sh === S
				? short
					? "roll"
					: "pop"
				: chain.includes(S.pid)
					? "roll"
					: w.rand() < ISO || deep
						? "none"
						: w.rand() < 0.45
							? "pop"
							: "roll",
		// (A man off the ball who gets it at the rim, and is not already
		// sat there, cuts for it.)
		cutter:
			sh.role === "spacer" && short && sh.mind.spot !== "dunker"
				? sh.pid
				: undefined,
		chain,
		goAt,
		swing,
	};
};

// The man to swing it to before the screen: off the ball, nothing else to
// do with the ball on its way (not in the chain, not cutting), out on the
// line - the nearest such to the man with it, and not right on him.
const swingTo = (w: World, r: Result): number | undefined => {
	const H = w.men.find((m) => m.role === "handler")!;
	let best: Man | undefined;
	let bd = Infinity;
	for (const m of w.men) {
		if (
			m.off &&
			m.role === "spacer" &&
			m.pid !== r.shooter &&
			m.pid !== r.ast &&
			m.mind.spot !== "dunker" &&
			outsideArc(w.rim, m.pos) > -3
		) {
			const d = Math.hypot(m.pos.x - H.pos.x, m.pos.y - H.pos.y);
			if (d > 10 && d < bd) {
				bd = d;
				best = m;
			}
		}
	}
	return best?.pid;
};

// Out to the corner on his side, a step behind the line.
const liftOut = (w: World, m: Man) => {
	const home = m.mind.home as { x: number; y: number };
	if (outsideArc(w.rim, home) >= 0.8) {
		return;
	}
	const out = w.rim.x < 47 ? 1 : -1;
	const y = home.y < w.rim.y ? w.rim.y - (ARC - 0.5) : w.rim.y + (ARC - 0.5);
	m.mind.home = { x: w.rim.x + out * 2, y };
	m.mind.spot = "corner";
};

export type Staged = {
	w: World;
	frames: TapeFrame[];
	// Dry runs: the tempo tried and when the shot went up each time.
	tries: { goAt: number; shot: number }[];
	// The soonest the play gets him that shot, played as fast as it goes:
	// asked for sooner, it has to start sooner.
	soonest: number;
};

// The possession, played to the engine's result. The later the screener
// sets off, the later the shot: the tempo is found by halving, a dry run a
// try, and the possession played for good with it.
export const stage = (
	st: Start,
	seed: number,
	r: Result,
	// (The frames this often, s.)
	every = 0.1,
): Staged => {
	const tries: Staged["tries"] = [];
	let swing: Plan["swing"];
	const run = (goAt: number, dry: boolean) => {
		const w = setUp(st, seed);
		w.plan = { ...makePlan(w, r, goAt, swing), dry };
		const frames = play(w, r.t + 3, every);
		if (dry) {
			tries.push({ goAt, shot: w.shotUp?.t0 ?? Infinity });
		}
		return { w, frames };
	};
	const shotAt = (goAt: number) => run(goAt, true).w.shotUp?.t0 ?? Infinity;
	const aim = r.t - LEAD;
	// (Time to spare, the ball goes round first: swung out and back, the
	// way real teams move it before the action - if the shot still comes
	// in time with it.)
	const to = swingTo(setUp(st, seed), r);
	let soonest = Infinity;
	if (to !== undefined && r.t > SWING_LEAST) {
		swing = { to, at: 0.3 + ((seed % 7) / 7) * 0.5 };
		soonest = shotAt(0);
		if (soonest >= aim - SWING_SPARE) {
			swing = undefined;
		}
	}
	if (!swing) {
		soonest = shotAt(0);
	}
	// (Halving - and done as soon as one is in time within CLOSE.)
	let goAt = 0;
	if (soonest < aim) {
		let lo = 0;
		let hi = r.t;
		for (let i = 0; i < TRIES; i++) {
			const mid = (lo + hi) / 2;
			const s = shotAt(mid);
			if (s < aim) {
				lo = mid;
				if (aim - s <= CLOSE) {
					break;
				}
			} else {
				hi = mid;
			}
		}
		goAt = lo;
	}
	return { ...run(goAt, false), tries, soonest };
};
