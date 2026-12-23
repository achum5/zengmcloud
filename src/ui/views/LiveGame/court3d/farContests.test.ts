import { assert, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { noFarContests } from "./farContests.ts";
import type { Pt } from "./geometry.ts";

// NOBODY GOES UP AT A SHOT FROM WAY OFF IT (see farContests.ts), to block it
// no more than to contest it - but whoever does get the ball got it.

const RIM = { x: 88.75, y: 25 };
const man = (pid: number, team: 0 | 1, at: Pt, acts: Act[]): Track => ({
	pid,
	team,
	start: at,
	moves: [],
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
// A dunk thrown down at 2000, him off the floor at 1650; one of theirs up at
// it at `at`, and the ball off his hand or not.
const upAt = (at: Pt, gets = false): Act[] => {
	const up: Act = { t0: 1500, t1: 2500, anim: "block", jump: [0.2, 0.8, 2] };
	const dunk: Act = { t0: 1400, t1: 2400, anim: "dunk", jump: [0.25, 0.9, 2] };
	const him = man(2, 1, at, [up]);
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 2000,
			t1: 2050,
			from: { pid: 1 },
			to: gets ? { pid: 2 } : { ...RIM, z: 10 },
		},
	];
	const tracks = [man(1, 0, { x: 86, y: 25 }, [dunk]), him];
	noFarContests({
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball,
	} as unknown as CourtTimeline);
	return him.acts;
};

test("nobody goes up to block a dunk from way off it", () => {
	assert.lengthOf(upAt({ x: 87, y: 28 }), 1);
	assert.lengthOf(upAt({ x: 80, y: 36 }), 0);
});

test("whoever gets to the ball keeps his block", () => {
	assert.lengthOf(upAt({ x: 87, y: 28 }, true), 1);
	assert.lengthOf(upAt({ x: 80, y: 36 }, true), 1);
});
