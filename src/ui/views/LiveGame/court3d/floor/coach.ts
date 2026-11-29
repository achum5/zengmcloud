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
// How many dry runs it takes to pin the tempo down.
const TRIES = 8;

export const makePlan = (w: World, r: Result, goAt: number): Plan => {
	const H = w.men.find((m) => m.role === "handler")!;
	const S = w.men.find((m) => m.role === "screener")!;
	const sh = man(w, r.shooter);
	const short = r.kind === "rim" || r.kind === "post";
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
	// A three for a man sat down low: he lifts to the corner first.
	if (sh.role === "spacer" && r.kind === "three") {
		liftOut(w, sh);
	}
	return {
		result: r,
		read,
		// (The screener rolls, unless it is his jumper.)
		screen: sh === S && !short ? "pop" : "roll",
		// (A man off the ball who gets it at the rim, and is not already
		// sat there, cuts for it.)
		cutter:
			sh.role === "spacer" && short && sh.mind.spot !== "dunker"
				? sh.pid
				: undefined,
		chain,
		goAt,
	};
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
export const stage = (st: Start, seed: number, r: Result): Staged => {
	const tries: Staged["tries"] = [];
	const run = (goAt: number, dry: boolean) => {
		const w = setUp(st, seed);
		w.plan = { ...makePlan(w, r, goAt), dry };
		const frames = play(w, r.t + 3);
		if (dry) {
			tries.push({ goAt, shot: w.shotUp?.t0 ?? Infinity });
		}
		return { w, frames };
	};
	const shotAt = (goAt: number) => run(goAt, true).w.shotUp?.t0 ?? Infinity;
	const aim = r.t - LEAD;
	const soonest = shotAt(0);
	let goAt = 0;
	if (soonest < aim) {
		let lo = 0;
		let hi = r.t;
		for (let i = 0; i < TRIES; i++) {
			const mid = (lo + hi) / 2;
			if (shotAt(mid) < aim) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		goAt = lo;
	}
	return { ...run(goAt, false), tries, soonest };
};
