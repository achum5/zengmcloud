import { assert, test } from "vitest";
import type { BallSeg, Track } from "./director.ts";
import { rimX } from "./geometry.ts";
import { handsOnFloor } from "./stepper.ts";

const protect = (left: boolean, help: number, reverse: boolean) => {
	const dir = Math.sign(rimX(0) - 47);
	const tracks = new Map<number, Track>();
	const add = (pid: number, ahead: number, side: number) => {
		tracks.set(pid, {
			pid,
			team: pid === 1 ? 0 : 1,
			start: { x: 47 + dir * ahead, y: 25 - dir * side },
			shown: [[0, true]],
			moves: [],
			acts: [],
			arms: [],
			faces: [],
			looks: [],
		});
	};
	add(1, 0, 0);
	if (!reverse) {
		add(2, 3, 0);
	}
	if (help !== 0) {
		add(3, 1, help * (left ? 3.2 : -3.2));
	}
	if (reverse) {
		add(2, 3, 0);
	}
	const ball: BallSeg[] = [
		{ kind: "hold", pid: 1, t0: 0, style: "dribble" },
		{ kind: "hold", pid: 1, t0: 3500, style: "hold" },
	];
	handsOnFloor(
		{ tracks, ball, beats: [], poss: [], cuts: [], end: 3500 },
		0,
		3500,
		() => 1,
		() => left,
	);
	return ball.some((s) => s.kind === "hold" && s.style === "cross" && s.away);
};

test("a square defender cannot mask a second defender on the ball hand", () => {
	for (const left of [false, true]) {
		assert.isFalse(protect(left, 0, false));
		assert.isFalse(protect(left, -1, false));
		assert.isTrue(protect(left, 1, false));
		assert.isTrue(protect(left, 1, true));
	}
});
