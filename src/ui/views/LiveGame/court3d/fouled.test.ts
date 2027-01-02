import { assert, describe, test } from "vitest";
import type { Act, CourtTimeline, Fx, Move, Track } from "./director.ts";
import {
	evalBall,
	evalPlayer,
	feelsAt,
	poseOf,
	runSpotOf,
	withBody,
} from "./evaluate.ts";
import { handsOnFouled, takesTheHit } from "./fouled.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { compile } from "./testGame.ts";

// A man going in at the rim from out in front of it, up off one foot and hit
// as he lets it go: by somebody stood there waiting for him, or by the man on
// his hip.
type Pt = { x: number; y: number };
const base = compile("a", 4).tl;
const DRIVER = 1;
const FOULER = 2;
const MATE = 3;
const UP = 3000;
const LET = 3380;
const DOWN = 3760;
const DROPS = 4300;
const LINE = 13_000;
const END = 30_000;
const stood = (p: Pt): Move[] => [
	{ t0: 0, t1: END, from: p, to: p, anim: "walk" },
];
const man = (pid: number, team: 0 | 1, moves: Move[]): Track => ({
	pid,
	team,
	start: moves[0]!.from,
	moves,
	acts: [],
	arms: [],
	faces: [[0, 1]],
	looks: [],
	shown: [[0, true]],
});
const LANDS = { x: 10, y: 25 };
// (So fast in, ft/s.)
const drives = (pace: number): Move[] => {
	const from = { x: LANDS.x + (pace * (DOWN - 1500)) / 1000, y: 25 };
	return [
		{ t0: 0, t1: 1500, from, to: from, anim: "walk" },
		{ t0: 1500, t1: DOWN, from, to: LANDS, anim: "run" },
		{ t0: DOWN, t1: END, from: LANDS, to: LANDS, anim: "walk" },
	];
};
const fouled = (
	pace: number,
	fouler: Pt,
	call: "shootingFoul" | "andOne" = "shootingFoul",
): CourtTimeline => {
	const shot: Act = {
		t0: UP - 300,
		t1: DOWN + 100,
		anim: "layup",
		// (Off the floor 760 ms: that high.)
		jump: [300 / (DOWN + 400 - UP), (DOWN - UP + 300) / (DOWN + 400 - UP), 2.3],
		hold: 2.4,
	} as unknown as Act;
	const by: Fx =
		call === "andOne"
			? { kind: "whistle", t: DROPS, call, team: 1, pid: FOULER, on: DRIVER }
			: { kind: "whistle", t: LET, call, team: 1, pid: FOULER, on: DRIVER };
	return {
		...base,
		tracks: new Map([
			[DRIVER, { ...man(DRIVER, 0, drives(pace)), acts: [shot] }],
			[FOULER, man(FOULER, 1, stood(fouler))],
			[MATE, man(MATE, 1, stood({ x: 16, y: 36 }))],
		]),
		ball: [
			{ kind: "hold", t0: 0, pid: DRIVER, style: "hold" },
			{
				kind: "fly",
				t0: LET,
				t1: DROPS,
				from: { pid: DRIVER },
				to: { x: 5.25, y: 25, z: 10 },
				arc: 2,
			},
			{ kind: "rest", t0: DROPS, at: { x: 5, y: 20, z: 0.4 } },
			{ kind: "hold", t0: LINE, pid: DRIVER, style: "hold" },
		] as CourtTimeline["ball"],
		fx: [by],
		beats: base.beats,
		cuts: [],
		clips: undefined,
		fast: [[LET + 1100, LINE - 300]],
		calm: [[LET + 1100, LINE - 300]],
		shots: [],
		end: END,
	};
};
const even = () => 0.5;
const body = bodyOf();
const hipsAt = (tl: CourtTimeline, pid: number, t: number) =>
	skeleton(body, poseOf(withBody(evalPlayer(tl, pid, t), body))).pelvis.u;
// (Where he is met: right in front of him as he lets it go.)
const inHisWay = (pace: number): Pt => ({
	x: LANDS.x + (pace * (DOWN - LET)) / 1000 - 1.4,
	y: 25,
});

describe("3D: fouled going up", () => {
	test("a man stood in front of him takes it in the chest, and goes down on his back", () => {
		const tl = fouled(14, inHisWay(14));
		const [hit] = takesTheHit(tl, even);
		assert.isTrue(hit!.chest);
		assert.equal(hit!.fouler, "flat");
		assert.equal(tl.fx[0]!.how, "block");
		// Down on the floor inside a second, further from the rim's side he
		// was hit from...
		assert.isBelow(hipsAt(tl, FOULER, hit!.t + 1000), 1);
		assert.isBelow(
			runSpotOf(tl.tracks.get(FOULER)!, hit!.t + 1500).x,
			inHisWay(14).x - 1.5,
		);
		// ... all of it seen at the pace it happened...
		for (const [a, b] of tl.fast) {
			assert.isTrue(b <= hit!.t || a > hit!.t + 2500);
		}
		// ... and up again before the ball is.
		assert.isAbove(hipsAt(tl, FOULER, LINE), 2.4);
	});

	test("the harder, the further; hardly at all, and he keeps his feet", () => {
		const [soft] = takesTheHit(fouled(6.5, inHisWay(6.5)), even);
		const [hard] = takesTheHit(fouled(16, inHisWay(16)), even);
		assert.notEqual(soft!.fouler, "flat");
		assert.isAbove(hard!.push, soft!.push * 2);
		assert.isAbove(hard!.knock, soft!.knock * 2);
	});

	test("rocked back and on his feet, he is there to be seen all the way", () => {
		const tl = fouled(8, inHisWay(8));
		const [hit] = takesTheHit(tl, even);
		assert.equal(hit!.fouler, "reel");
		for (let t = hit!.t - 300; t < hit!.t + 1200; t += 20) {
			const { x, y, z, yaw } = evalPlayer(tl, FOULER, t);
			assert.isTrue([x, y, z, yaw].every(Number.isFinite), `${t - hit!.t} ms`);
		}
	});

	test("he gets it off through it, knocked off his line from when they meet", () => {
		// (Coming across at him from the side, and through where he is.)
		const x = inHisWay(14).x + 1;
		const from = { x, y: 14 };
		const to = { x, y: 27 };
		const at = LET + 250;
		const across = (): CourtTimeline => {
			const tl = fouled(14, from);
			tl.tracks.get(FOULER)!.moves = [
				{ t0: 0, t1: 2500, from, to: from, anim: "walk" },
				{ t0: 2500, t1: at, from, to, anim: "run" },
				{ t0: at, t1: END, from: to, to, anim: "walk" },
			];
			return tl;
		};
		const plain = across();
		const was = evalBall(plain, LET - 20, () => body);
		const tl = across();
		const [hit] = takesTheHit(tl, even);
		assert.isFalse(hit!.chest);
		const now = evalBall(tl, LET - 20, () => body);
		// (Met as he goes up, not as he lets it go; the ball still his till he does, as
		// far over by then as he is.)
		assert.isBelow(hit!.t, LET - 100);
		const spot = (of: CourtTimeline) =>
			runSpotOf(of.tracks.get(DRIVER)!, LET - 20);
		const over = {
			x: spot(tl).x - spot(plain).x,
			y: spot(tl).y - spot(plain).y,
		};
		assert.isAbove(over.y, 0.1);
		assert.closeTo(now.x - was.x, over.x, 0.5);
		assert.closeTo(now.y - was.y, over.y, 0.5);
		assert.isBelow(Math.abs(now.z - was.z), 0.3);
		// (Away from the man who hit him.)
		assert.isAbove(runSpotOf(tl.tracks.get(DRIVER)!, DOWN).y, 25.1);
	});

	test("one that counts is blown as it happens; nobody near him, nobody hit", () => {
		const tl = fouled(14, { x: 30, y: 45 }, "andOne");
		assert.deepEqual(takesTheHit(tl, even), []);
		assert.isBelow(tl.fx[0]!.t, LET + 300);
	});

	test("left feet away from him, he runs to him for it, and has a hand on him", () => {
		for (const from of [
			{ x: 21, y: 28 },
			{ x: 26, y: 33 },
			// (Gone back down the floor already.)
			{ x: 55, y: 30 },
		]) {
			const tl = fouled(14, from, "andOne");
			assert.deepEqual(takesTheHit(tl, even), []);
			handsOnFouled(tl);
			const by = tl.tracks.get(FOULER)!;
			const at = (t: number) => runSpotOf(by, t);
			const S = runSpotOf(tl.tracks.get(DRIVER)!, LET);
			const P = at(LET);
			assert.isBelow(Math.hypot(P.x - S.x, P.y - S.y), 2.6);
			// (At a run, not over the floor in a step.)
			for (let t = LET - 4500; t < LET + 4000; t += 50) {
				const [a, b] = [at(t), at(t + 50)];
				assert.isBelow(Math.hypot(a.x - b.x, a.y - b.y) / 0.05, 25);
			}
			const on = feelsAt(tl, FOULER, LET + 40)!.find((f) => f.pid === DRIVER)!;
			assert.isAbove(Math.max(on.R, on.L), 0.35);
			assert.isUndefined(feelsAt(tl, FOULER, LET + 1500));
		}
	});
});
