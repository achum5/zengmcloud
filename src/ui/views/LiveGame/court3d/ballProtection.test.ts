import { assert, test } from "vitest";
import type { BallSeg, Track } from "./director.ts";
import { rimX } from "./geometry.ts";
import { beatsOnFloor, handsThroughout, sizesHimUp } from "./stepper.ts";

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
		const tl = { tracks, ball, beats: [], poss: [], cuts: [], end: 3500 };
		beatsOnFloor(tl, 0, 3500, () => handle);
		handsThroughout(
			tl,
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
		beatsOnFloor(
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
				handsThroughout(
					{
						tracks: new Map([[pid, handler]]),
						ball,
						beats: [],
						poss: [],
						cuts: [],
						end: 2000,
					},
					() => 1,
					() => false,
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

test("one dribble on from another is one: a hand chosen for the bounce over the join, all the way up the floor", () => {
	// (Four pieces of his dribble back to back, a bounce or two each, from his
	// own end on.)
	let over = 0;
	let bounces = 0;
	const dir = Math.sign(rimX(0) - 47);
	for (let pid = 100; pid < 160; pid++) {
		const at = (t: number) => ({ x: 47 + dir * (t / 125 - 30), y: 25 });
		const handler: Track = {
			pid,
			team: 0,
			start: at(0),
			shown: [[0, true]],
			moves: [
				{ t0: 0, t1: 4000, from: at(0), to: at(4000), anim: "dribble" },
			] as Track["moves"],
			acts: [],
			arms: [],
			faces: [],
			looks: [],
		};
		const ball: BallSeg[] = [0, 1000, 2000, 3000].map((t0) => ({
			kind: "hold",
			pid,
			t0,
			style: "dribble",
			hand: "R",
			rate: 2,
		}));
		ball.push({ kind: "hold", pid, t0: 4000, style: "hold" });
		handsThroughout(
			{
				tracks: new Map([[pid, handler]]),
				ball,
				beats: [],
				poss: [],
				cuts: [],
				end: 4500,
			},
			() => 0.55,
			() => false,
		);
		bounces += 7;
		// (Each on in the hand the one before it left it in.)
		let hand = (ball[0] as { hand?: "L" | "R" }).hand;
		for (const s of ball) {
			if (s.kind !== "hold" || s.style === "hold") {
				continue;
			}
			assert.equal(s.hand, hand);
			if (s.style === "cross") {
				over += 1;
				hand = hand === "L" ? "R" : "L";
			}
		}
	}
	// (Theirs, bringing it up: 34 bounces in 100.)
	assert.isAbove(over / bounces, 0.24);
	assert.isBelow(over / bounces, 0.44);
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

// Out of a catch his man is there already: the first bounce goes down on the
// far side of him, the catch just done with or not - not in his strong hand
// whoever is there. And told which dribbles to go by, he leaves the rest.
test("the first bounce out of a catch is away from his man too", () => {
	const dir = Math.sign(rimX(0) - 47);
	const stood = (
		pid: number,
		team: number,
		ahead: number,
		side: number,
	): Track => ({
		pid,
		team: team as 0 | 1,
		start: { x: 47 + dir * ahead, y: 25 - dir * side },
		shown: [[0, true]],
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
	});
	let away = 0;
	for (let pid = 100; pid < 200; pid++) {
		// (A right-hander, his man over on his right.)
		const han = stood(pid, 0, 0, 0);
		han.moves.push({
			t0: 0,
			t1: 3000,
			from: { ...han.start },
			to: { x: han.start.x + dir * 24, y: 25 },
		} as Track["moves"][number]);
		const man = stood(2, 1, 1, -3);
		man.moves.push({
			t0: 0,
			t1: 3000,
			from: { ...man.start },
			to: { x: man.start.x + dir * 24, y: man.start.y },
		} as Track["moves"][number]);
		han.acts.push({ t0: 360, t1: 560, anim: "catch" });
		const first: BallSeg = { kind: "hold", pid, t0: 500, style: "dribble" };
		const ball: BallSeg[] = [
			{ kind: "hold", pid, t0: 400, style: "hold" },
			first,
			{ kind: "hold", pid, t0: 1700, style: "hold" },
		];
		const tl = {
			tracks: new Map([
				[pid, han],
				[2, man],
			]),
			ball,
			beats: [],
			poss: [],
			cuts: [],
			end: 2000,
		};
		handsThroughout(
			tl,
			() => 0.6,
			() => false,
			undefined,
			new Set<BallSeg>(),
		);
		assert.isUndefined(first.hand);
		handsThroughout(
			tl,
			() => 0.6,
			() => false,
			undefined,
			new Set<BallSeg>([first]),
		);
		away += (ball[1] as { hand?: string }).hand === "L" ? 1 : 0;
	}
	assert.isAbove(away, 85);
});
