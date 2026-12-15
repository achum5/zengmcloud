import { assert, test } from "vitest";
import type { BallSeg, Track } from "./director.ts";
import { rimX } from "./geometry.ts";
import { handsOnFloor, ownMovesOffFloor } from "./stepper.ts";

const protect = (
	left: boolean,
	help: number,
	reverse: boolean,
	other: [number, number] = [3, 0],
) => {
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
		add(2, other[0], left ? -other[1] : other[1]);
	}
	if (help !== 0) {
		add(3, 1, help * (left ? 3.2 : -3.2));
	}
	if (reverse) {
		add(2, other[0], left ? -other[1] : other[1]);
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

test("balanced traps do not force a switch based on defender order", () => {
	for (const left of [false, true]) {
		for (const reverse of [false, true]) {
			assert.isFalse(protect(left, 1, reverse, [1, 3.2]));
		}
	}
});

test("side pressure at the bounce beats a closer defender near midline", () => {
	for (const left of [false, true]) {
		for (const reverse of [false, true]) {
			assert.isTrue(protect(left, 1, reverse, [3, 0.6]));
		}
	}
});

test("planning a dribble leaves the next floor window intact", () => {
	const handler: Track = {
		pid: 1,
		team: 0,
		start: { x: 47, y: 25 },
		shown: [[0, true]],
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
	};
	for (const [next, hand] of [
		[3000, "R"],
		[3000, "L"],
		[3400, "R"],
		[3400, "L"],
	] as const) {
		const ball: BallSeg[] = [
			{ kind: "hold", pid: 1, t0: 0, style: "dribble" },
			{ kind: "hold", pid: 1, t0: next, style: "dribble", hand, rate: 2 },
			{ kind: "hold", pid: 1, t0: 6000, style: "hold" },
		];
		const after = ball.slice(1).map((s) => ({ ...s }));
		handsOnFloor(
			{
				tracks: new Map([[1, handler]]),
				ball,
				beats: [],
				poss: [],
				cuts: [],
				end: 6000,
			},
			0,
			3000,
			() => 1,
			() => true,
		);
		assert.deepEqual(
			ball.filter((s) => s.t0 >= 3000),
			after,
		);
		assert.isAbove(ball.filter((s) => s.t0 < 3000).length, 1);
	}
});

test("a one-way move must leave the next crossover in its starting hand", () => {
	const pid = 2;
	const handler: Track = {
		pid,
		team: 0,
		start: { x: (47 + rimX(0)) / 2, y: 25 },
		shown: [[0, true]],
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
	};
	for (const hand of ["R", "L"] as const) {
		for (const style of ["cross", "hold"] as const) {
			const ball: BallSeg[] = [
				{ kind: "hold", pid, t0: 0, style: "dribble", hand, rate: 2 },
				{ kind: "hold", pid, t0: 1500, style, hand, rate: 2 },
			];
			const next = { ...ball[1]! };
			ownMovesOffFloor(
				{
					tracks: new Map([[pid, handler]]),
					ball,
					beats: [],
					poss: [],
					cuts: [],
					end: 2000,
				},
				[],
				() => 1,
			);
			assert.deepEqual(ball.at(-1), next);
			const last = ball.at(-2)!;
			assert.equal(
				last.kind === "hold" && last.hand === hand,
				style === "cross",
			);
		}
	}
});
