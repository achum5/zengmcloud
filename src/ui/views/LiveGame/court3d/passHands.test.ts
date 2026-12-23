import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { facingAt } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { LETS, letSide, passHands } from "./passHands.ts";
import { bodyOf, holdBall, OVERHEAD_LET, poseNow } from "./poses.ts";

const man = (pid: number, team: 0 | 1, at: Pt, faces: Pt, acts: Act[] = []) =>
	({
		pid,
		team,
		start: at,
		moves: [],
		acts: acts.map((a) => ({ ...a, look: faces })),
		arms: [],
		faces: [[0, faces]],
		looks: [],
		shown: [[0, true]],
	}) as unknown as Track;

// A pass 16 ft across the floor, a man of theirs in front of the passer and
// one in front of the man it goes to, each so far to the right of it (ft).
const thrown = (
	byPasser: number,
	byCatcher?: number,
	{ faces, others = [] }: { faces?: Pt; others?: Pt[] } = {},
) => {
	const from = { x: 30, y: 25 };
	const to = { x: 46, y: 25 };
	const passer = man(1, 0, from, faces ?? to, [
		{ t0: 880, t1: 1180, anim: "pass" },
	]);
	const pass = passer.acts[0]!;
	pass.look = to;
	if (faces) {
		// (Just had it, looking there.)
		pass.t0 = 920;
		passer.acts.unshift({ t0: 500, t1: 920, anim: "catch", look: faces });
	}
	const catcher = man(2, 0, to, from, [{ t0: 1510, t1: 1710, anim: "catch" }]);
	const theirs = [man(11, 1, { x: 34.5, y: 25 + byPasser }, from)];
	if (byCatcher !== undefined) {
		theirs.push(man(12, 1, { x: 42, y: 25 + byCatcher }, to));
	}
	for (const [k, at] of others.entries()) {
		theirs.push(man(13 + k, 1, at, from));
	}
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "fly", t0: 1000, t1: 1600, from: { pid: 1 }, to: { pid: 2 } },
		{ kind: "hold", t0: 1600, pid: 2, style: "hold" },
	] as BallSeg[];
	const tl = {
		tracks: new Map([passer, catcher, ...theirs].map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: [],
		poss: [[0, 0]],
		cuts: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	passHands(tl);
	return {
		pass,
		taken: catcher.acts[0]!,
		fly: ball[1] as Extract<BallSeg, { kind: "fly" }>,
		tl,
	};
};

describe("the hand a pass leaves", () => {
	test("out on the open side of a man in front of him", () => {
		// (Nobody near its way: as it was.)
		assert.strictEqual(thrown(8).pass.anim, "pass");
		assert.isBelow(letSide(thrown(1).pass), -1.5);
		assert.isAbove(letSide(thrown(-1).pass), 1.5);
	});
	test("up over them when no hand gets it round them", () => {
		// (One right there on each side of it.)
		const { pass, taken, fly } = thrown(0.7, undefined, {
			others: [
				{ x: 36, y: 23.4 },
				{ x: 37.5, y: 25 },
			],
		});
		assert.strictEqual(pass.anim, "passOverhead");
		assert.strictEqual(taken.catchAt, "high");
		// (There when it was, and out of his hands as they are up there.)
		assert.strictEqual(fly.t1, 1600);
		assert.approximately(
			pass.t0 + OVERHEAD_LET * (pass.t1 - pass.t0),
			fly.t0,
			1,
		);
		// (Round the one man alone he does not need to.)
		assert.notStrictEqual(thrown(0.7).pass.anim, "passOverhead");
	});
	test("the open side of him by the way he is turned as he throws it", () => {
		// (Coming round to it off a look the other way, still a good way round
		// as it leaves him: his own right is not the right of the pass.)
		for (const from of [-1, 1]) {
			for (const by of [-1.2, 1.2]) {
				const { pass, tl } = thrown(by, undefined, {
					faces: { x: 24, y: 25 + from * 20 },
				});
				const yaw = facingAt(tl, 1, 1000);
				assert.isBelow(Math.cos(yaw), 0.8);
				const l = LETS.find((x) => x.straight === pass.anim)!;
				const y = Math.sin(yaw) * l.f + Math.cos(yaw) * letSide(pass);
				assert.isAbove(-y * Math.sign(by), 0.5, `${from} ${by} ${pass.anim}`);
			}
		}
	});
	test("let go just when it was, the ball taken out there first", () => {
		const { pass } = thrown(1);
		assert.strictEqual(pass.t1, 1180);
		assert.isAtMost(pass.t0, 800);
		const [, let_] = pass.clock!;
		assert.approximately(pass.t0 + let_![0] * (pass.t1 - pass.t0), 1000, 1);
		assert.strictEqual(let_![1], 0.4);
	});
	test("taken out on the open side of a man in front of the other one", () => {
		assert.isUndefined(thrown(8).taken.catchAt);
		// (He faces back down it: its right is his left.)
		const right = thrown(8, 1.5).taken;
		assert.strictEqual(right.catchAt, "side");
		assert.isAbove(letSide(right), 0);
		assert.isBelow(letSide(thrown(8, -1.5).taken), 0);
	});
	test("the ball where his hands really have it as he lets it go", () => {
		const body = bodyOf();
		for (const l of LETS) {
			for (const anim of [l.straight, l.bounce]) {
				const { ball } = holdBall(body, poseNow(anim, 0.4), anim);
				assert.approximately(ball.s, -l.s, 0.35, `${anim} s`);
				assert.approximately(ball.f, l.f, 0.45, `${anim} f`);
			}
		}
	});
});
