import { assert, test } from "vitest";
import type { BallSeg, Track } from "./director.ts";
import { rimX } from "./geometry.ts";
import { handsOnFloor, ownMovesOffFloor, sizesHimUp } from "./stepper.ts";

// Over a lot of handlers stood square to the rim, a helper over on one side
// of them (`help`: 1 on the strong hand's, -1 on the other's): the share of
// his dribble the ball spends in the strong hand - and each man's own ball.
const inStrong = (
	left: boolean,
	help: number,
	reverse: boolean,
	other: [number, number] = [3, 0],
	handle = 1,
) => {
	const dir = Math.sign(rimX(0) - 47);
	const balls: BallSeg[][] = [];
	let strong = 0;
	let all = 0;
	for (let pid = 100; pid < 160; pid++) {
		const tracks = new Map<number, Track>();
		const add = (id: number, ahead: number, side: number) => {
			tracks.set(id, {
				pid: id,
				team: id === pid ? 0 : 1,
				start: { x: 47 + dir * ahead, y: 25 - dir * side },
				shown: [[0, true]],
				moves: [],
				acts: [],
				arms: [],
				faces: [],
				looks: [],
			});
		};
		add(pid, 0, 0);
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
			{ kind: "hold", pid, t0: 0, style: "dribble" },
			{ kind: "hold", pid, t0: 3500, style: "hold" },
		];
		handsOnFloor(
			{ tracks, ball, beats: [], poss: [], cuts: [], end: 3500 },
			0,
			3500,
			() => handle,
			() => left,
		);
		ball.forEach((s, i) => {
			if (s.kind === "hold" && s.style === "dribble") {
				const ms = ball[i + 1]!.t0 - s.t0;
				all += ms;
				strong += s.hand === (left ? "L" : "R") ? ms : 0;
			}
		});
		balls.push(ball);
	}
	return { share: strong / all, balls };
};

test("a square defender cannot mask a second defender on the ball hand", () => {
	for (const left of [false, true]) {
		const alone = inStrong(left, 0, false).share;
		const on = inStrong(left, 1, false).share;
		assert.isAbove(alone, 0.5);
		assert.isAbove(inStrong(left, -1, false).share, alone);
		assert.isBelow(on, 0.45);
		assert.equal(inStrong(left, 1, true).share, on);
	}
});

test("the finer his handle, the more he takes it from hand to hand", () => {
	const crosses = (handle: number) =>
		inStrong(false, 0, false, [4, 0], handle).balls.reduce(
			(n, ball) =>
				n + ball.filter((s) => s.kind === "hold" && s.style === "cross").length,
			0,
		);
	assert.isAbove(crosses(1), crosses(0.6) * 1.2);
	assert.isAbove(crosses(0.6), crosses(0.2) * 1.5);
	// (And the ball away from his man, whoever he is.)
	for (const handle of [0.2, 1]) {
		assert.isBelow(inStrong(false, 1, false, [3, 0], handle).share, 0.5);
	}
});

test("who is told of first in a trap makes no difference", () => {
	for (const left of [false, true]) {
		assert.deepEqual(
			inStrong(left, 1, false, [1, 3.2]).balls,
			inStrong(left, 1, true, [1, 3.2]).balls,
		);
		// (One on each side of him: neither has it all his own way.)
		const trap = inStrong(left, 1, false, [1, 3.2]).share;
		assert.isAbove(trap, inStrong(left, 1, false).share);
		assert.isBelow(trap, inStrong(left, -1, false).share);
	}
});

test("side pressure at the bounce beats a closer defender near midline", () => {
	for (const left of [false, true]) {
		for (const reverse of [false, true]) {
			assert.isBelow(inStrong(left, 1, reverse, [3, 0.6]).share, 0.5);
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
	for (const hand of ["R", "L"] as const) {
		for (const style of ["cross", "hold"] as const) {
			let over = 0;
			for (let pid = 100; pid < 130; pid++) {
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
				// (A crossover right up to the pickup comes up in the other hand.)
				const last = ball.at(-2)!;
				if (last.kind === "hold") {
					over += (last.hand === hand) === (last.style === "cross") ? 1 : 0;
				}
			}
			if (style === "cross") {
				assert.equal(over, 0);
			} else {
				assert.isAbove(over, 3);
			}
		}
	}
});

test("a handler all but stood sizes his man up, and one flat out does not", () => {
	const dir = Math.sign(rimX(0) - 47);
	const acts = (pace: number, handle: number) => {
		let n = 0;
		for (let pid = 100; pid < 120; pid++) {
			const man = (id: number, ahead: number): Track => ({
				pid: id,
				team: id === pid ? 0 : 1,
				start: { x: 47 + dir * (12 + ahead), y: 25 },
				shown: [[0, true]],
				moves:
					pace === 0
						? []
						: [
								{
									t0: 0,
									t1: 3000,
									from: { x: 47 + dir * (12 + ahead), y: 25 },
									to: { x: 47 + dir * (12 + ahead + pace * 3), y: 25 },
									anim: "dribble",
								} as Track["moves"][number],
							],
				acts: [],
				arms: [],
				faces: [],
				looks: [],
			});
			const tracks = new Map([
				[pid, man(pid, 0)],
				[2, man(2, 4)],
			]);
			sizesHimUp(
				{
					tracks,
					ball: [
						{ kind: "hold", pid, t0: 0, style: "dribble" },
						{ kind: "hold", pid, t0: 3000, style: "hold" },
					],
					beats: [],
					poss: [],
					cuts: [],
					end: 3000,
				},
				() => handle,
			);
			n += tracks.get(pid)!.acts.length;
			assert.lengthOf(tracks.get(2)!.acts, 0);
		}
		return n;
	};
	assert.isAbove(acts(0, 0.9), acts(0, 0.5));
	assert.isAbove(acts(0, 0.5), 0);
	assert.equal(acts(0, 0.2), 0);
	assert.equal(acts(6, 0.9), 0);
});
