import { assert, test } from "vitest";
import { finishTravel } from "./finishTravel.ts";

test("finishes keep horizontal momentum in the air and brake after landing", () => {
	const p = finishTravel(4.5, 1 / 3, 3, 18);
	assert.equal(p.speed, 4.5);
	assert.equal(p.airDistance, 1.5);
	assert.equal(p.brakeSeconds, 0.25);
	assert.equal(p.brakeDistance, 0.5625);
	// Landing velocity is the initial velocity of the recovery step.
	assert.equal(2 * p.brakeDistance / p.brakeSeconds, p.speed);
});

test("flight and recovery share the available landing space", () => {
	for (const room of [0, 1e-9, 0.1, 1, 3, 10]) {
		for (const air of [0, 0.1, 0.4, 0.8]) {
			const p = finishTravel(7, air, room, 18);
			assert.isAtMost(p.airDistance + p.brakeDistance, room + 1e-9);
			assert.isAtMost(p.speed, 7);
			assert.isAtLeast(p.speed, 0);
			assert.closeTo(p.airDistance, p.speed * air, 1e-9);
		}
	}
});

test("the rendered layup carries speed through the descent", { timeout: 60_000 }, async () => {
	const { compile } = await import("./testGame.ts");
	const { evalPlayer } = await import("./evaluate.ts");
	const { tl } = compile("b", 30);
	const finishes = [...tl.tracks.values()].flatMap(tr =>
		tr.acts.filter(a => a.anim === "layup" && a.jump).map(a => ({ pid: tr.pid, a })),
	).sort((a, b) => a.a.t0 - b.a.t0);
	const { pid, a } = finishes[0]!;
	const speed = (u: number, v: number) => {
		const start = a.t0 + (a.t1 - a.t0) * u;
		const end = a.t0 + (a.t1 - a.t0) * v;
		const p = evalPlayer(tl, pid, start);
		const q = evalPlayer(tl, pid, end);
		return Math.hypot(q.x - p.x, q.y - p.y) * 1000 / (end - start);
	};
	// Both intervals are after release and before the 0.93 landing phase.
	const early = speed(0.62, 0.72);
	const late = speed(0.8, 0.9);
	assert.isAbove(early, 1);
	assert.closeTo(late, early, early * 0.1);
});
