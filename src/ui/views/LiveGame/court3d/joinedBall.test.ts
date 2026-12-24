import { assert, describe, test } from "vitest";
import type { BallSeg } from "./director.ts";
import { joinedBall } from "./parts.ts";

const hold = (
	t0: number,
	pid: number,
	style: "hold" | "dribble" | "cross",
): BallSeg => ({ kind: "hold", t0, pid, style });
const told = (list: BallSeg[]) =>
	list.map((s) => (s.kind === "hold" ? `${s.t0} ${s.pid} ${s.style}` : s.kind));

describe("the ball, over the join of two parts", () => {
	test("bounced before it and after it, he never picked it up between", () => {
		assert.deepEqual(
			told(
				joinedBall(
					[hold(0, 1, "hold"), hold(1000, 1, "dribble"), hold(4900, 1, "hold")],
					[
						hold(1000, 1, "dribble"),
						hold(5200, 1, "dribble"),
						hold(6000, 1, "hold"),
					],
					5000,
				),
			),
			["0 1 hold", "1000 1 dribble", "5200 1 dribble", "6000 1 hold"],
		);
		assert.deepEqual(
			told(
				joinedBall(
					[hold(4000, 1, "cross")],
					[hold(5100, 1, "hold"), hold(6500, 1, "dribble")],
					5000,
				),
			),
			["4000 1 cross", "6500 1 dribble"],
		);
	});

	test("picked up for good, held all along, or somebody else's: as it was", () => {
		assert.deepEqual(
			told(
				joinedBall(
					[hold(4000, 1, "dribble"), hold(4800, 1, "hold")],
					[hold(4800, 1, "hold"), hold(5500, 2, "dribble")],
					5000,
				),
			),
			["4000 1 dribble", "4800 1 hold", "5500 2 dribble"],
		);
		assert.deepEqual(
			told(
				joinedBall(
					[hold(4000, 1, "hold")],
					[hold(5500, 1, "dribble"), hold(6000, 1, "hold")],
					5000,
				),
			),
			["4000 1 hold", "5500 1 dribble", "6000 1 hold"],
		);
	});
});
