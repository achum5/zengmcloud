import { assert, test } from "vitest";
import { finishTravel } from "./finishTravel.ts";

test("finishes keep horizontal momentum in the air and brake after landing", () => {
	const p = finishTravel(4.5, 1 / 3, 3, 18);
	assert.equal(p.speed, 4.5);
	assert.equal(p.airDistance, 1.5);
	assert.equal(p.brakeSeconds, 0.25);
	assert.equal(p.brakeDistance, 0.5625);
	// Landing velocity is the initial velocity of the recovery step.
	assert.equal((2 * p.brakeDistance) / p.brakeSeconds, p.speed);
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

test(
	"the rendered layup carries speed through the descent",
	{ timeout: 60_000 },
	async () => {
		const { compileStepped } = await import("./testGame.ts");
		const { evalPlayer } = await import("./evaluate.ts");
		const { tl } = compileStepped("b", 30);
		const finishes = [...tl.tracks.values()]
			.flatMap((tr) =>
				tr.acts
					.filter((a) => a.anim === "layup" && a.jump)
					.map((a) => ({ pid: tr.pid, a })),
			)
			.sort((a, b) => a.a.t0 - b.a.t0);
		const { pid, a } = finishes[0]!;
		const speed = (u: number, v: number) => {
			const start = a.t0 + (a.t1 - a.t0) * u;
			const end = a.t0 + (a.t1 - a.t0) * v;
			const p = evalPlayer(tl, pid, start);
			const q = evalPlayer(tl, pid, end);
			return (Math.hypot(q.x - p.x, q.y - p.y) * 1000) / (end - start);
		};
		// Both intervals are after release and before the 0.93 landing phase.
		const early = speed(0.62, 0.72);
		const late = speed(0.8, 0.9);
		assert.isAbove(early, 1);
		assert.closeTo(late, early, early * 0.1);
	},
);

test(
	"a dunk he does not hang on flies in, is slowed by the hit on the rim, and eases off on the floor",
	{ timeout: 60_000 },
	async () => {
		const { compileStepped, whenOf } = await import("./testGame.ts");
		const { evalPlayer } = await import("./evaluate.ts");
		// (A game where nobody stands in his way under the rim.)
		const { tl } = compileStepped("fall24", 10);
		const [finish] = [...tl.tracks.values()].flatMap((tr) =>
			tr.acts
				.filter((a) => a.rim?.grip.length === 0)
				.map((a) => ({ pid: tr.pid, a })),
		);
		assert.isDefined(finish);
		const { pid, a } = finish!;
		const speed = (start: number, end: number) => {
			const at = (phase: number) => whenOf(a, phase);
			const p = evalPlayer(tl, pid, at(start));
			const q = evalPlayer(tl, pid, at(end));
			return (1000 * Math.hypot(q.x - p.x, q.y - p.y)) / (at(end) - at(start));
		};
		const before = speed(0.12, 0.16);
		const rise = speed(0.27, 0.37);
		const fall = speed(0.55, 0.65);
		// Off the floor at the pace of his run in - not pulled up under the rim
		// and up from a standstill.
		assert.isAbove(rise, 3);
		assert.closeTo(rise, before, before * 0.3);
		// The hit on the rim takes some of it; nothing more does in the air.
		assert.isBelow(fall, rise);
		assert.closeTo(speed(0.69, 0.79), fall, Math.max(0.05, fall * 0.1));
		// Back on the floor he runs on out of it, easing off as NBA dunkers do
		// (see director.ts EASE_OFF): slower at once, and half that and less
		// within some six tenths of a second.
		const down = speed(0.85, 0.95);
		assert.isBelow(down, fall);
		// (Till he jogs off to what he does next.)
		const eased = [1, 1.05, 1.1, 1.15].map((u) => speed(u, u + 0.05));
		assert.isBelow(Math.min(...eased), fall * 0.5);
	},
);

test(
	"spacing keeps a blocked dunk on course past a nearby player",
	{ timeout: 60_000 },
	async () => {
		const { compileStepped, whenOf } = await import("./testGame.ts");
		const { evalPlayer, floorSpotOf } = await import("./evaluate.ts");
		const { BODY_MIN } = await import("./solid.ts");
		for (const seed of ["fall140", "fall69"]) {
			const { tl } = compileStepped(seed, 10);
			const tracks = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
			const [finish] = tracks.flatMap((tr) =>
				tr.acts.filter((a) => a.rim?.grip.length === 0).map((a) => ({ tr, a })),
			);
			assert.isDefined(finish);
			const { tr, a } = finish!;
			const at = (phase: number) => whenOf(a, phase);
			const point = (phase: number) => evalPlayer(tl, tr.pid, at(phase));
			// (Coming down, after the hit on the rim: see DUNK_HIT.)
			const start = point(0.55);
			const middle = point(0.65);
			const end = point(0.79);
			// Extrapolate the initial descent in both axes. Equal speed alone
			// could still conceal a sideways step in midair.
			const scale = (at(0.79) - at(0.55)) / (at(0.65) - at(0.55));
			assert.isBelow(
				Math.hypot(
					end.x - start.x - scale * (middle.x - start.x),
					end.y - start.y - scale * (middle.y - start.y),
				),
				// (An inch or two is the man who blocks it, a foot from him, eased
				// off him.)
				0.15,
			);
			let nearest = Infinity;
			for (let t = at(0.45); t < at(0.81); t += 10) {
				const p = floorSpotOf(tr, t)!;
				for (const other of tracks) {
					if (other === tr) {
						continue;
					}
					const q = floorSpotOf(other, t);
					if (q) {
						nearest = Math.min(nearest, Math.hypot(q.x - p.x, q.y - p.y));
					}
				}
			}
			assert.isAtLeast(nearest, BODY_MIN - 0.1);
			assert.isBelow(nearest, 4);
		}
	},
);
