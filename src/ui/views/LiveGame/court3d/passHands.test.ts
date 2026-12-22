import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import type { Pt } from "./geometry.ts";
import { LETS, letSide, passHands } from "./passHands.ts";
import { bodyOf, holdBall, poseNow } from "./poses.ts";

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
const thrown = (byPasser: number, byCatcher?: number) => {
	const from = { x: 30, y: 25 };
	const to = { x: 46, y: 25 };
	const passer = man(1, 0, from, to, [{ t0: 880, t1: 1180, anim: "pass" }]);
	const catcher = man(2, 0, to, from, [{ t0: 1510, t1: 1710, anim: "catch" }]);
	const theirs = [man(11, 1, { x: 34.5, y: 25 + byPasser }, from)];
	if (byCatcher !== undefined) {
		theirs.push(man(12, 1, { x: 42, y: 25 + byCatcher }, to));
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
	return { pass: passer.acts[0]!, taken: catcher.acts[0]! };
};

describe("the hand a pass leaves", () => {
	test("out on the open side of a man in front of him", () => {
		// (Nobody near its way: as it was.)
		assert.strictEqual(thrown(8).pass.anim, "pass");
		assert.isBelow(letSide(thrown(1).pass), -1.5);
		assert.isAbove(letSide(thrown(-1).pass), 1.5);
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
		const right = thrown(8, 1).taken;
		assert.strictEqual(right.catchAt, "side");
		assert.isAbove(letSide(right), 0);
		assert.isBelow(letSide(thrown(8, -1).taken), 0);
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
