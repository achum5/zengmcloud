import { assert, describe, test } from "vitest";
import { meetsTheBall } from "./blocks.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalBall, evalPlayer, runSpotOf, withBody } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { bodyOf, standingReach } from "./poses.ts";
import { signatureOf } from "./possession/signature.ts";
import { compile } from "./testGame.ts";

// HIS HAND ON THE BALL (see blocks.ts): up in front of the shooter or beside him,
// no higher than it takes, a hand on it as it leaves the shooter's.

const base = compile("a", 4).tl;
const GO = 5000;
const AT = 5110;
const RIM = { x: 88.75, y: 25 };
// A jumper from S, and a man out at him from P, there at Q as it goes.
const blocked = (S: Pt, P: Pt, Q: Pt, needed = 9000, inches?: number) => {
	const man = (pid: number, team: 0 | 1, start: Pt): Track => ({
		pid,
		team,
		start,
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
		shown: [[0, true]],
	});
	const by = man(1, 0, S);
	by.acts = [
		{ t0: 4400, t1: 5500, anim: "shoot", look: RIM, jump: [0.3, 0.9, 1.4] },
	];
	const him = man(2, 1, P);
	him.moves = [{ t0: 4000, t1: AT, from: P, to: Q, anim: "run", v0: 9, v1: 9 }];
	him.acts = [{ t0: 4700, t1: 5700, anim: "block", jump: [0.1, 0.9, 3] }];
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "fly", t0: GO, t1: AT, from: { pid: 1 }, to: { pid: 2 } },
		{
			kind: "fly",
			t0: AT,
			t1: AT + 900,
			from: { pid: 2 },
			to: { x: 78, y: 30, z: 0.4 },
		},
		{ kind: "hold", t0: needed, pid: 2, style: "hold" },
	];
	const tl = {
		...base,
		...(inches
			? { gaits: new Map([[2, { sig: signatureOf(2, undefined), inches }]]) }
			: {}),
		tracks: new Map([by, him].map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	const made = meetsTheBall(tl, () => 0.5);
	return { tl, made, by, him };
};
const S = { x: 66, y: 25 };

describe("a hand on the ball", () => {
	test("in front of him, an arm from it, no nearer him than two bodies", () => {
		const { tl, made, him } = blocked(S, { x: 78, y: 24 }, { x: 69, y: 25 });
		assert.strictEqual(made.length, 1);
		const { at, high } = made[0]!;
		const act = him.acts.find((a) => a.anim === "block")!;
		assert.strictEqual(act.handTo!.t, AT);
		const P = runSpotOf(him, AT);
		assert.isAbove(P.x, S.x);
		assert.isBelow(Math.hypot(P.x - at.x, P.y - at.y), 2);
		assert.isAbove(Math.hypot(P.x - S.x, P.y - S.y), 1.6);
		// (Up as far as it takes, not three feet off the floor every time.)
		const reach = standingReach(bodyOf(tl.gaits?.get(2)?.inches));
		assert.isBelow(high, Math.max(0.5, at.z - reach + 1.2));
		assert.strictEqual(act.jump![2], high);
		// (The ball is there as his hand is.)
		const b = evalBall(tl, AT, () => bodyOf())!;
		assert.isBelow(Math.hypot(b.x - at.x, b.y - at.y, b.z - at.z), 0.05);
	});

	test("not round behind him, for having run by him by then", () => {
		const { him } = blocked(S, { x: 78, y: 21 }, { x: 64.4, y: 24 });
		const P = runSpotOf(him, AT);
		assert.isAbove(P.x, S.x - 0.6);
	});

	test("no higher than it takes him, as tall as he is, and down as gravity has it", () => {
		for (const inches of [73, 79, 86]) {
			const { tl, made } = blocked(
				S,
				{ x: 78, y: 24 },
				{ x: 69, y: 25 },
				9000,
				inches,
			);
			const body = bodyOf(inches);
			const z = (t: number) => withBody(evalPlayer(tl, 2, t), body).z;
			let [top, at] = [0, 0];
			for (let t = AT - 500; t < AT + 500; t += 5) {
				if (z(t) > top) {
					[top, at] = [z(t), t];
				}
			}
			assert.closeTo(top, made[0]!.high, 0.02, `${inches} inches`);
			assert.closeTo((top - z(at + 100)) / 0.005, 32.2, 2, `${inches} inches`);
		}
	});

	test("up from his own run if the ball is his too soon after", () => {
		const Q = { x: 69, y: 25 };
		const { made, him } = blocked(S, { x: 78, y: 24 }, Q, AT + 250);
		assert.strictEqual(made.length, 1);
		const P = runSpotOf(him, AT);
		assert.isBelow(Math.hypot(P.x - Q.x, P.y - Q.y), 0.05);
		assert.isDefined(him.acts.find((a) => a.anim === "block")!.handTo);
	});
});
