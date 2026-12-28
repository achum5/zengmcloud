import { assert, describe, test } from "vitest";
import { alongShape, evenShape, paceAlong, runMs, runShape } from "../motion.ts";
import type { Act, BallSeg, Move, Track } from "../director.ts";
import {
	carryThrough,
	inTime,
	spotAt,
	throughBoards,
	throughContests,
	throughDrives,
	throughJumpers,
	throughPasses,
	throughPullUps,
	throughReaches,
	throughStands,
} from "./through.ts";

// Dips, gathers and landing brakes cover the integral of a linear change in pace.
// Check staging and the evaluator's motion curve against that same path.
const checkRamp = (tr: Track, m: Move) => {
	const duration = (m.t1 - m.t0) / 1000;
	const distance = Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
	const shape = (m.steady ? evenShape : runShape)(distance, duration, m.v0, m.v1);
	const mid = spotAt(tr, (m.t0 + m.t1) / 2);
	const expected = ((3 * m.v0! + m.v1!) * duration) / 8;
	assert.closeTo(Math.hypot(mid.x - m.from.x, mid.y - m.from.y), expected, 1e-6);
	assert.closeTo(alongShape(shape, duration / 2), expected, 1e-6);
	assert.closeTo(paceAlong(shape, duration / 2), (m.v0! + m.v1!) / 2, 1e-6);
};

const track = (moves: Move[], acts: Act[] = []): Track => ({
	pid: 1,
	team: 0,
	start: { ...moves[0]!.from },
	moves,
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [],
});
const run = (t0: number, t1: number, x0: number, x1: number): Move => ({
	t0,
	t1,
	from: { x: x0, y: 20 },
	to: { x: x1, y: 20 },
	anim: "run",
});
const stand = (t0: number, t1: number, x: number): Move => ({
	t0,
	t1,
	from: { x, y: 20 },
	to: { x, y: 20 },
	anim: "stand" as Move["anim"],
});
const act = (t0: number, t1: number, anim: Act["anim"], extra = {}): Act => ({
	t0,
	t1,
	anim,
	...extra,
});

describe("on through the catch", () => {
	test("a run stood for the catch goes on through it, stopped on the play's spot before his shot goes up", () => {
		const tr = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[
				act(1700, 1900, "catch"),
				act(2000, 3000, "shoot", { jump: [0.28, 0.87, 1.5] }),
			],
		);
		assert.isTrue(carryThrough(tr, 1800));
		const [a, b] = tr.moves;
		assert.strictEqual(a!.t1, 1800);
		assert.isAtLeast(a!.v1!, 1.5);
		assert.isAtMost(a!.v1!, 7);
		assert.isBelow(a!.to.x, 60);
		// (Stopped on the spot by the time he goes up, not before he starts.)
		assert.strictEqual(b!.v0, a!.v1);
		assert.strictEqual(b!.v1, 0);
		assert.deepEqual(b!.to, { x: 60, y: 20 });
		assert.isAbove(b!.t1, 2000);
		assert.isAtMost(b!.t1, 2000 + 0.28 * 1000 - 60 + 1e-9);
		// (And stood there from then.)
		assert.strictEqual(tr.moves.at(-1)!.t0, b!.t1);
		assert.deepEqual(tr.moves.at(-1)!.from, { x: 60, y: 20 });
	});

	test("never faster at the catch than he could stop from in the time", () => {
		const tr = track(
			[run(0, 1000, 20, 60), stand(1000, 4000, 60)],
			[
				act(1300, 1500, "catch"),
				act(1600, 2400, "triple"),
				act(1600, 2000, "jab"),
			],
		);
		assert.isTrue(carryThrough(tr, 1400));
		const [a, b] = tr.moves;
		const T = (b!.t1 - b!.t0) / 1000;
		assert.isAtMost(a!.v1! / T, 11 + 1e-9);
	});

	test("a pass straight on is thrown on the way", () => {
		const tr = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[act(1700, 1900, "catch"), act(1900, 2200, "pass")],
		);
		assert.isTrue(carryThrough(tr, 1800));
		assert.strictEqual(tr.moves[1]!.t1, 1800 + 450);
	});

	test("off on another run straight after it, he goes on into that one", () => {
		const tr = track(
			[run(0, 1500, 40, 60), stand(1500, 1900, 60), run(1900, 4000, 60, 90)],
			[act(1700, 1900, "catch")],
		);
		assert.isTrue(carryThrough(tr, 1800));
		assert.strictEqual(tr.moves.length, 2);
		const [a, b] = tr.moves;
		assert.strictEqual(a!.t1, b!.t0);
		assert.deepEqual(a!.to, b!.from);
		assert.isAbove(a!.v1!, 1.5);
		assert.strictEqual(a!.v1, b!.v0);
	});

	test("turning back the way he came, he plants", () => {
		const tr = track(
			[run(0, 1500, 40, 60), stand(1500, 1900, 60), run(1900, 4000, 60, 30)],
			[act(1700, 1900, "catch")],
		);
		carryThrough(tr, 1800);
		const b = tr.moves.find((m) => m.t0 >= 1800 && m.from.x !== m.to.x)!;
		// (A change of no more than 4 ft/s in the way he is going.)
		assert.isAtMost(2 * (b.v0 ?? 0), 4 + 1e-9);
	});

	test("a pass thrown off the dribble leaves his hands on the move, and is caught on the move", () => {
		const passer = {
			...track(
				[run(0, 1700, 40, 60), stand(1700, 4000, 60)],
				[act(1880, 2180, "pass")],
			),
			pid: 1,
		};
		const catcher = {
			...track(
				[
					{
						...run(1000, 2100, 60, 75),
						from: { x: 60, y: 40 },
						to: { x: 75, y: 40 },
					},
					{
						...stand(2100, 4000, 75),
						from: { x: 75, y: 40 },
						to: { x: 75, y: 40 },
					},
				],
				[act(2310, 2510, "catch")],
			),
			pid: 2,
		};
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 1850, pid: 1, style: "hold" },
			{ kind: "fly", t0: 2000, t1: 2400, from: { pid: 1 }, to: { pid: 2 } },
			{ kind: "hold", t0: 2400, pid: 2, style: "hold" },
		];
		const tracks = new Map([
			[1, passer],
			[2, catcher],
		]);
		assert.strictEqual(throughPasses(tracks, ball), 2);
		assert.strictEqual(passer.moves[0]!.t1, 2000);
		assert.isAbove(passer.moves[0]!.v1!, 1.5);
		assert.strictEqual(catcher.moves[0]!.t1, 2400);
		assert.isAbove(catcher.moves[0]!.v1!, 1.5);
		checkRamp(passer, passer.moves[1]!);
		checkRamp(catcher, catcher.moves[1]!);
	});

	test("a landed jump in recovery cannot authorize a new pull-up gather", () => {
		const shooter = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[act(1900, 2900, "shoot", { jump: [0.28, 0.87, 1.5] })],
		);
		const before = structuredClone(shooter.moves);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 1700, pid: 1, style: "hold" },
			{ kind: "fly", t0: 2850, t1: 3800, from: { pid: 1 }, to: { x: 88, y: 25, z: 10 } },
		];
		assert.strictEqual(throughPullUps(new Map([[1, shooter]]), ball), 0);
		assert.deepEqual(shooter.moves, before);
	});

	test("a provisional pickup respects a defender crossing the incoming run", () => {
		const shooter = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[act(1900, 2900, "shoot", { jump: [0.28, 0.87, 1.5] })],
		);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 1700, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 3100,
				from: { pid: 1 },
				to: { x: 88, y: 25, z: 10 },
			},
		];
		const free = structuredClone(shooter);
		assert.strictEqual(throughPullUps(new Map([[1, free]]), ball), 1);
		const x = spotAt(free, 1200).x;
		const defender = track([{
			...run(700, 1700, x, x),
			from: { x, y: 10 }, to: { x, y: 30 }, steady: true, v0: 20, v1: 20,
		}]);
		defender.team = 1;
		defender.pid = 2;
		for (let t = 700; t <= 1700; t++) {
			assert.isAbove(Math.hypot(spotAt(shooter, t).x - x, spotAt(defender, t).y - 20), 1.5);
		}
		const original = structuredClone(shooter.moves);
		const spacing = new Set([shooter.moves[0]!]);
		assert.strictEqual(throughPullUps(new Map([[1, shooter], [2, defender]]), ball, spacing), 0);
		assert.deepEqual(shooter.moves, original);
		assert.strictEqual(spacing.size, 1);
	});

	test("a pull-up is gathered into off the dribble, stopped on the spot before he goes up", () => {
		const shooter = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[act(1900, 2900, "shoot", { jump: [0.28, 0.87, 1.5] })],
		);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 1700, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 3100,
				from: { pid: 1 },
				to: { x: 88, y: 25, z: 10 },
			},
		];
		assert.strictEqual(throughPullUps(new Map([[1, shooter]]), ball), 1);
		const [a, b] = shooter.moves;
		checkRamp(shooter, b!);
		assert.strictEqual(a!.t1, 1700);
		assert.isAtLeast(a!.v1!, 1.5);
		assert.deepEqual(b!.to, { x: 60, y: 20 });
		assert.strictEqual(b!.v1, 0);
		assert.isAtMost(b!.t1, 1900 + 0.28 * 1000 - 60 + 1e-9);
	});

	test("a short drive keeps its pickup pace when the original gather survives", () => {
		for (const x of [8, 16]) {
			const shooter = track(
				[
					{ ...run(0, 1500, x, 12), steady: true, v0: 5.7, anim: "dribble" },
					stand(1500, 4000, 12),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const tracks = new Map([[1, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
				{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
			];
			assert.strictEqual(throughPullUps(tracks, ball), 1);
			assert.strictEqual(throughJumpers(tracks, ball), 0);
			const [drive, gather] = shooter.moves;
			const shape = (drive!.steady ? evenShape : runShape)(
				Math.abs(drive!.to.x - x), 1.5, drive!.v0, drive!.v1,
			);
			assert.closeTo(paceAlong(shape, 1.5), gather!.v0!, 1e-6);
			assert.closeTo(paceAlong(shape, 0), 5.7, 1e-6);
			assert.strictEqual(gather!.t0, 1500);
			checkRamp(shooter, gather!);
		}
	});

	test("a short settling step leaves the remaining dip for takeoff", () => {
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "hold" },
			{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
		];
		for (const stop of [1580, 1581, 1630]) {
			const step = { ...run(1300, stop, 22.4, 22), v1: 0 };
			const shooter = track(
				[step, stand(stop, 4000, 22)],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const before = structuredClone(step);
			assert.strictEqual(throughJumpers(new Map([[1, shooter]]), ball), 1);
			assert.deepEqual(shooter.moves[0], before);
			const dip = shooter.moves[1]!;
			assert.strictEqual(dip.t0, stop);
			assert.strictEqual(dip.t1, 1830);
			checkRamp(shooter, dip);
			assert.strictEqual(dip.v1, shooter.moves[2]!.v0);
		}
	});

	test("a held three shortens the dip without crossing the arc", () => {
		const x = 29.85;
		const shooter = track(
			[{ ...stand(0, 4000, x), from: { x, y: 25 }, to: { x, y: 25 } }],
			[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
		);
		shooter.pid = 5;
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 5, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 2950,
				from: { pid: 5 },
				to: { x: 5.25, y: 25, z: 10 },
			},
		];
		assert.strictEqual(throughJumpers(new Map([[5, shooter]]), ball), 1);
		const air = shooter.moves.find((m) => m.t0 === 1830)!;
		checkRamp(shooter, shooter.moves.find((m) => m.t1 === air.t0)!);
		assert.strictEqual(air.v0, 2.4);
		assert.closeTo(air.from.x, x - 2.4 * 0.125, 1e-6);
		assert.isAtLeast(air.from.x, 5.25 + 23.75 + 0.5);
	});

	test("a side-step keeps its separation when full drift would leave the court", () => {
		for (const side of [-1, 1]) {
			const y = 25 + side * 20.9;
			const hop: Move = {
				...run(900, 1460, 22, 22),
				from: { x: 22, y: y - side * 2.6 },
				to: { x: 22, y },
				anim: "shuffle",
			};
			const shooter = track(
				[hop, { ...stand(1460, 4000, 22), from: { x: 22, y }, to: { x: 22, y } }],
				[
					act(860, 1460, "stepBack", { jump: [0.25, 0.85, 0.4] }),
					act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] }),
				],
			);
			shooter.pid = 5;
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: 860, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const before = structuredClone(hop);
			assert.strictEqual(throughJumpers(new Map([[5, shooter]]), ball), 1);
			assert.deepEqual(shooter.moves[0], before);
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			assert.strictEqual(air.v0, 2.6);
			assert.closeTo((air.from.y - y) * side, 2.6 * 0.125, 1e-6);
			assert.closeTo((spotAt(shooter, 2100).y - y) * side, 2.6 * 0.395, 1e-6);
			assert.isAtMost(Math.abs(spotAt(shooter, 3000).y - 25), 23.4);
		}
	});

	test("short drives keep a braking stride when full drift cannot fit", () => {
		let reference: Track | undefined;
		for (const pickup of [1501, 1550, 1633, 1634, 1700]) {
			const shooter = track(
				[
					{ ...run(900, pickup, 25.3, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughPullUps(tracks, ball), pickup <= 1633 ? 1 : 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const plant = shooter.moves.find((m) => m.t0 === 1700);
			assert.isTrue(plant !== undefined);
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			assert.isAbove(plant!.v0!, air.v0!);
			assert.strictEqual(plant!.v1, air.v0);
			assert.strictEqual(air.v0, 3.8);
			// The pickup can divide the stride without moving the shooter.
			reference ??= shooter;
			for (const t of [1500, 1550, 1633, 1634, 1700, 1830, 2100]) {
				assert.closeTo(spotAt(shooter, t).x, spotAt(reference, t).x, 1e-6);
			}
			assert.strictEqual(ball[1]!.t0, pickup);
			assert.deepEqual(plant!.to, air.from);
			assert.strictEqual(air.from.x, 22);
		}
	});

	test("a hard pull-up checks approach speed before taking the drawn drift", () => {
		for (const [start, pickup, distance, sign] of [
			[750, 1800, 15.75, -1],
			[750, 1800, 15.75, 1],
			[700, 1700, 14.75, -1],
			[700, 1700, 14.75, 1],
			[600, 1650, 14.75, -1],
			[600, 1650, 14.75, 1],
			[1200, 1800, 9, -1],
			[1200, 1800, 9, 1],
		] as const) {
			const shooter = track(
				[
					{ ...run(start, pickup, 22 + sign * distance, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughPullUps(tracks, ball), 0);
			if (start === 750) {
				// Neither launch fits the cap. Use the available dribble
				// time when it reduces the peak without changing takeoff.
				shooter.acts.unshift(act(400, 650, "catch"));
				assert.strictEqual(throughJumpers(tracks, ball), 1);
				const [drive, air] = shooter.moves;
				assert.strictEqual(drive!.t0, 650);
				assert.strictEqual(drive!.t1, 1830);
				assert.strictEqual(air!.v0, drive!.v1);
				const peak = runShape(distance, 1.18, 0, drive!.v1).vc;
				assert.isAbove(peak, 18);
				for (const speed of [4.5, 3.8, 2.6, 1.5, 0.9]) {
					assert.isBelow(peak, runShape(distance, 1.08, 0, speed).vc);
					assert.isAtMost(peak, runShape(distance, 1.18, 0, speed).vc);
				}
				continue;
			}
			if (pickup === 1700) {
				// The quickest drift minimizes peak speed at the scripted
				// start, but only a slower exit fits after the catch.
				shooter.acts.unshift(act(400, 600, "catch"));
				assert.strictEqual(throughJumpers(tracks, ball), 1);
				const [drive, air] = shooter.moves;
				assert.strictEqual(drive!.t0, 600);
				assert.strictEqual(drive!.t1, 1830);
				assert.strictEqual(air!.v0, drive!.v1);
				assert.isAbove(runShape(distance, 1.23, 0, 4.5).vc, 18);
				assert.isAtMost(runShape(distance, 1.23, 0, drive!.v1).vc, 18);
				continue;
			}
			if (pickup === 1800) {
				const free = structuredClone(shooter);
				assert.strictEqual(throughJumpers(new Map([[5, free]]), ball), 1);
				console.log("tie",distance,free.moves.map(m=>[m.t0,m.t1,m.v0,m.v1]));
				// With free dribble time the drive can brake before takeoff.
				const [drive, brake, plant, air] = free.moves;
				assert.isBelow(drive!.t0, start);
				assert.strictEqual(drive!.t1, 1500);
				assert.strictEqual(drive!.v1, 5.7);
				assert.strictEqual(brake!.v0, drive!.v1);
				assert.strictEqual(brake!.v1, 4.8);
				assert.strictEqual(plant!.t0, 1700);
				assert.strictEqual(plant!.v0, brake!.v1);
				assert.strictEqual(plant!.t1, 1830);
				assert.strictEqual(air!.v0, plant!.v1);
				const duration = (drive!.t1 - drive!.t0) / 1000;
				assert.isAtMost(runShape(Math.abs(drive!.to.x - drive!.from.x), duration, 0, drive!.v1).vc, 18);
				// Repeating the dribble marker must not erase time already
				// spent controlling the ball before this hard drive.
				const repeated = structuredClone(shooter);
				const markers: BallSeg[] = [
					ball[0]!,
					{ kind: "hold", t0: start, pid: 5, style: "dribble" },
					...ball.slice(1),
				];
				assert.strictEqual(throughJumpers(new Map([[5, repeated]]), markers), 1);
				assert.deepEqual(repeated.moves, free.moves);
				for (const boundary of [
					{ kind: "hold", t0: 900, pid: 5, style: "hold" },
					{ kind: "hold", t0: 900, pid: 2, style: "dribble" },
					{ kind: "fly", t0: 900, t1: start, from: { pid: 2 }, to: { pid: 5 } },
				] as const) {
					const interrupted = structuredClone(shooter);
					const sequence = [markers[0]!, boundary, ...markers.slice(1)];
					assert.strictEqual(throughJumpers(new Map([[5, interrupted]]), sequence), 1);
					assert.strictEqual(interrupted.moves[0]!.t0, start);
				}
				// A catch can leave enough time for a legal peak even when
				// the full acceleration and braking ramps won't fit.
				const late = structuredClone(shooter);
				late.acts.unshift(act(900, 1100, "catch"));
				assert.strictEqual(throughJumpers(new Map([[5, late]]), ball), 1);
				const [bounded, flight] = late.moves;
				assert.strictEqual(bounded!.t0, 1100);
				assert.strictEqual(bounded!.t1, 1830);
				assert.strictEqual(flight!.v0, bounded!.v1);
				assert.isAtMost(runShape(distance, 0.73, 0, bounded!.v1).vc, 18);
				for (const obstacle of ["catch", "move"]) {
					const busy = structuredClone(shooter);
					const approach = busy.moves[0]!;
					if (obstacle === "catch") {
						busy.acts.unshift(act(900, start, "catch"));
					} else {
						busy.moves.unshift(stand(900, start, approach.from.x));
					}
					assert.strictEqual(throughJumpers(new Map([[5, busy]]), ball), 1);
					assert.strictEqual(approach.t0, start);
				}
				// No earlier launch if possession begins at the first step.
				ball[0]!.t0 = start;
			}
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const drive = shooter.moves[0]!;
			const air = shooter.moves[1]!;
			assert.strictEqual(drive.t0, start);
			assert.strictEqual(drive.t1, 1830);
			assert.strictEqual(air.t0, drive.t1);
			assert.strictEqual(air.v0, 3.8);
			const duration = (drive.t1 - start) / 1000;
			const stride = runShape(distance, duration, drive.v0, drive.v1);
			if (pickup === 1650) {
				assert.isAtMost(stride.vc, 18);
			} else {
				// No measured exit fits the limit. Keep the least demanding one.
				for (const speed of [4.5, 3.8, 2.6, 1.5, 0.9]) {
					const peak = runShape(distance, duration, drive.v0, speed).vc;
					assert.isAbove(peak, 18);
					assert.isAtMost(stride.vc, peak);
				}
			}
			assert.strictEqual(stride.v1, air.v0);
		}
	});

	test("a shortened steady drive carries its actual pace into braking or directly into takeoff", () => {
		for (const [start, pickup, x] of [
			[0, 1650, 15],
			[0, 1650, 29],
			// A final step starting at the first sample has no separate plant.
			[1500, 1800, 21],
			[1500, 1800, 23],
		] as const) {
			const shooter = track(
				[
					{ ...run(start, pickup, x, 22), steady: true, v0: 5.7, anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const drive = shooter.moves[0]!;
			assert.strictEqual(drive.t1, start === 0 ? 1500 : 1830);
			const duration = (drive.t1 - drive.t0) / 1000;
			const shape = (drive.steady ? evenShape : runShape)(
				Math.abs(drive.to.x - drive.from.x), duration, drive.v0, drive.v1,
			);
			assert.closeTo(paceAlong(shape, 0), 5.7, 1e-6);
			assert.closeTo(paceAlong(shape, duration), shooter.moves[1]!.v0!, 1e-6);
			if (start === 0) {
				assert.strictEqual(shooter.moves[1]!.v0, 5.7);
				assert.strictEqual(shooter.moves.find((m) => m.t0 === 1700)!.v0, 4.8);
			} else {
				assert.strictEqual(shooter.moves[1]!.v0, 4.5);
			}
		}
	});

	for (const [entry, distance, exit] of [
		[0, 9, 4.5], [4.8, 9, 4.5], [5.7, 9, 4.5], [5.7, 11.25, 3.8],
		[5.7, 13, 3.8], [0, 13, 4.5],
	] as const) {
		test(`a hard pull-up carries a ${entry} ft/s entry through a ${distance} ft drive`, () => {
			let reference: Track | undefined;
			for (const pickup of [1633, 1634]) {
				const shooter = track(
					[
						{ ...run(1000, pickup, 22 + distance, 22), v0: entry, anim: "dribble" },
						stand(pickup, 4000, 22),
					],
					[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
				);
				shooter.pid = 5;
				const tracks = new Map([[5, shooter]]);
				const ball: BallSeg[] = [
					{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
					{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
					{
						kind: "fly",
						t0: 2100,
						t1: 2950,
						from: { pid: 5 },
						to: { x: 5.25, y: 25, z: 10 },
					},
				];
				assert.strictEqual(throughPullUps(tracks, ball), pickup <= 1633 ? 1 : 0);
				if (entry === 5.7 && distance === 9) {
					if (pickup === 1634) {
						// The preferred exit crowds a rotating defender before takeoff.
						const x = 28.55;
						const defender = track([{
							...run(900, 1900, x, x), steady: true, v0: 14, v1: 14,
							from: { x, y: 13 }, to: { x, y: 27 },
						}]);
						defender.team = 1;
						defender.pid = 2;
						const covered = structuredClone(shooter);
						const free = structuredClone(shooter);
						assert.strictEqual(throughJumpers(new Map([[5, free]]), ball), 1);
						assert.strictEqual(throughJumpers(new Map([[5, covered], [2, defender]]), ball), 1);
						const gap = (tr: Track) => Math.min(...Array.from({ length: 931 }, (_, i) =>
							Math.hypot(spotAt(tr, 900 + i).x - x, spotAt(defender, 900 + i).y - 20),
						));
						assert.isBelow(gap(free), 1.5);
						assert.isAbove(gap(covered), 1.5);
						assert.strictEqual(covered.moves[0]!.v1, 2.6);
						assert.strictEqual(covered.moves[1]!.v0, 2.6);
						assert.strictEqual(covered.moves[0]!.t1, free.moves[0]!.t1);
					}
					const rushed = structuredClone(shooter);
					const first: Move = { ...run(300, 900, 34.5, 32.5), anim: "dribble", v1: entry };
					const cut: Move = {
						...run(900, 1000, 32.5, 31), anim: "dribble", v0: entry, v1: entry,
					};
					// The first step has no earlier possession time. Recover
					// its acceleration time from the slower step after it.
					for (const [pushLength, length, start, v0] of [
						[2, 1.5, 0, undefined],
						[2, 6, 0, undefined],
						[4, 8, 0, undefined],
						[9, 8, 0, undefined],
						// A moving start cannot use the idle time before it.
						[2, 7, 100, 4.8],
					] as const) {
						const burst = structuredClone(shooter);
						const fast: Move = {
							...run(start, start + 100, 31 + length + pushLength, 31 + length),
							anim: "dribble", v0, v1: entry,
						};
						const slow: Move = {
							...run(start + 100, 1000, 31 + length, 31),
							anim: "dribble", v0: entry, v1: entry,
						};
						burst.moves.unshift(fast, slow);
						burst.start = { ...fast.from };
						throughJumpers(new Map([[5, burst]]), ball);
						assert.strictEqual(fast.t0, start);
						assert.strictEqual(fast.v0, v0);
						assert.strictEqual(fast.t1, slow.t0);
						assert.strictEqual(slow.t1, 1000);
						for (const leg of [fast, slow]) {
							const shape = runShape(leg.from.x - leg.to.x,
								(leg.t1 - leg.t0) / 1000, leg.v0, leg.v1);
							if (pushLength === 9) {
								// With only a second for 17 feet from rest, compare
								// against the burst that rejecting the plan leaves.
								assert.isBelow(shape.vc, runShape(pushLength, 0.1, 0, entry).vc);
							} else {
								assert.isAtMost(shape.vc, 18);
							}
							assert.strictEqual(shape.v0, leg.v0 ?? 0);
							assert.strictEqual(shape.v1, entry);
						}
					}
					const combo = structuredClone(shooter);
					const push = { ...first, t1: 650, from: { ...first.from, x: 36 }, to: first.from };
					const cross = { ...cut, t0: 650, t1: 750, from: first.from, to: first.to };
					const settle = { ...cut, t0: 750 };
					combo.moves.unshift(push, cross, settle);
					combo.start = { ...push.from };
					throughJumpers(new Map([[5, combo]]), ball);
					assert.strictEqual(push.t1, cross.t0);
					assert.strictEqual(cross.t1, 750);
					assert.deepEqual(settle, { ...cut, t0: 750 });
					assert.isAtMost(runShape(2, (cross.t1 - cross.t0) / 1000, entry, entry).vc, 18);
					rushed.moves.unshift(first, cut);
					rushed.start = { ...first.from };
					const stopped = structuredClone(rushed);
					stopped.moves[1]!.v1 = 0;
					throughJumpers(new Map([[5, stopped]]), ball);
					assert.strictEqual(stopped.moves[1]!.v1, 0);
					assert.strictEqual(stopped.moves[1]!.t0, 900);
					const planted = structuredClone(rushed);
					planted.moves[1]!.v0 = 0;
					throughJumpers(new Map([[5, planted]]), ball);
					assert.strictEqual(planted.moves[1]!.v0, 0);
					const stopAtGather = structuredClone(rushed);
					stopAtGather.moves[2]!.v0 = 0;
					throughJumpers(new Map([[5, stopAtGather]]), ball);
					assert.strictEqual(stopAtGather.moves[2]!.v0, 0);
					const approachOnly = structuredClone(rushed);
					delete approachOnly.moves[2]!.v0;
					throughJumpers(new Map([[5, approachOnly]]), ball);
					const missingEntry = structuredClone(rushed);
					delete missingEntry.moves[1]!.v0;
					throughJumpers(new Map([[5, missingEntry]]), ball);
					const partial = structuredClone(rushed);
					delete partial.moves[1]!.v1;
					throughJumpers(new Map([[5, partial]]), ball);
					throughJumpers(new Map([[5, rushed]]), ball);
					assert.isBelow(cut.t0, 900);
					assert.deepEqual(partial.moves, rushed.moves);
					assert.deepEqual(approachOnly.moves, rushed.moves);
					assert.deepEqual(missingEntry.moves, rushed.moves);
					assert.strictEqual(first.t1, cut.t0);
					assert.strictEqual(cut.t1, 1000);
					assert.strictEqual(rushed.moves[2]!.t0, cut.t1);
					assert.isAtMost(runShape(1.5, (cut.t1 - cut.t0) / 1000, entry, entry).vc, 18);
				}
				if (entry === 5.7 && distance === 13) {
					// Normal ramp times alone would rule out an earlier launch.
					const tight = structuredClone(shooter);
					const sequence = structuredClone(ball);
					sequence[0]!.t0 = 300;
					tight.moves.unshift(
						{ ...run(300, 650, 40, 38), anim: "dribble", v1: entry },
						{ ...run(650, 750, 38, 36.5), anim: "dribble", v0: entry, v1: entry },
						{ ...run(750, 1000, 36.5, 35), anim: "dribble", v0: entry, v1: entry },
					);
					tight.start = { ...tight.moves[0]!.from };
					const guarded = structuredClone(tight);
					// A rotating defender can cover the preferred early launch.
					const rotation = track([{
						...run(900, 1900, 28.85, 28.85), steady: true, v0: 14, v1: 14,
						from: { x: 28.85, y: 13 }, to: { x: 28.85, y: 27 },
					}]);
					rotation.team = 1;
					rotation.pid = 2;
					// A deeper rotation requires a later launch between the usual splits.
					const deep = structuredClone(rotation);
					deep.start.x = deep.moves[0]!.from.x = deep.moves[0]!.to.x = 24.75;
					const trapped = structuredClone(tight);
					const fitted = throughJumpers(new Map([[5, trapped], [2, deep]]), sequence);
					const lastStride = trapped.moves[3]!;
					assert.strictEqual(fitted, 1);
					assert.strictEqual(lastStride.t1, 1830);
					assert.strictEqual(lastStride.v1, trapped.moves[4]!.v0);
					assert.strictEqual(lastStride.v1, 3.8);
					let start = 300;
					for (const m of trapped.moves.slice(0, 4)) {
						assert.strictEqual(m.t0, start);
						assert.isAtMost(runShape(m.from.x - m.to.x, (m.t1 - start) / 1000, m.v0, m.v1).vc, 18);
						start = m.t1;
					}
					for (let t = 900; t <= 1830; t++) {
						assert.isAbove(Math.hypot(spotAt(trapped, t).x - 24.75, spotAt(deep, t).y - 20), 1.5);
					}
					const retry = structuredClone(tight);
					assert.strictEqual(throughJumpers(new Map([[5, retry], [2, rotation]]), sequence), 1);
					const drive = retry.moves[3]!;
					assert.strictEqual(drive.t1, 1830);
					assert.strictEqual(drive.t0, retry.moves[2]!.t1);
					assert.strictEqual(drive.v1, retry.moves[4]!.v0);
					assert.isAtMost(runShape(distance, (drive.t1 - drive.t0) / 1000, entry, drive.v1).vc, 18);
					const oneSided = structuredClone(tight);
					delete oneSided.moves[3]!.v0;
					throughJumpers(new Map([[5, oneSided]]), sequence);
					throughJumpers(new Map([[5, tight]]), sequence);
					assert.deepEqual(oneSided.moves, tight.moves);
					const separation = (player: Track) => Math.min(...Array.from({ length: 931 }, (_, i) =>
						Math.hypot(spotAt(player, 900 + i).x - 28.85, spotAt(rotation, 900 + i).y - 20),
					));
					assert.strictEqual(drive.v1, 2.6);
					assert.isBelow(separation(tight), 1.5);
					assert.isAbove(separation(retry), 1.5);
					const x = 35.45;
					const defender = track([{ ...run(350, 950, x, x), steady: true,
						v0: 16, v1: 16, from: { x, y: 15.2 }, to: { x, y: 24.8 } }]);
					defender.team = 1;
					defender.pid = 2;
					const clearance = (player: Track) => Math.min(...Array.from({ length: 601 }, (_, i) =>
						Math.hypot(spotAt(player, 350 + i).x - x, spotAt(defender, 350 + i).y - 20),
					));
					assert.isAbove(clearance(guarded), 1.5);
					assert.isBelow(clearance(tight), 1.5);
					const guardedTracks = new Map([[5, guarded], [2, defender]]);
					const guardedBefore = structuredClone(guarded.moves);
					const help = structuredClone(defender);
					help.moves[0]!.from.x = help.moves[0]!.to.x = help.start.x = 38.45;
					const alternate = structuredClone(guarded);
					assert.strictEqual(throughJumpers(new Map([[5, alternate], [2, help]]), sequence), 1);
					const earlyGap = (player: Track) => Math.min(...Array.from({ length: 601 }, (_, i) =>
						Math.hypot(spotAt(player, 350 + i).x - 38.45, spotAt(help, 350 + i).y - 20),
					));
					assert.isBelow(earlyGap(tight), 1.5);
					assert.isAbove(earlyGap(alternate), 1.5);
					assert.strictEqual(alternate.moves[3]!.v1, 2.6);
					assert.strictEqual(alternate.moves[3]!.t1, 1830);
					for (const m of alternate.moves.slice(0, 4)) {
						assert.isAtMost(runShape(m.from.x - m.to.x, (m.t1 - m.t0) / 1000, m.v0, m.v1).vc, 18);
					}
					assert.strictEqual(throughJumpers(guardedTracks, sequence), 0);
					const split = structuredClone(sequence);
					split.splice(1, 0, { kind: "hold", t0: 1100, pid: 5, style: "dribble" });
					assert.strictEqual(throughJumpers(guardedTracks, split), 0);
					assert.deepEqual(guarded.moves, guardedBefore);
					let clock = 300;
					for (const step of tight.moves.slice(0, 4)) {
						assert.strictEqual(step.t0, clock);
						const shape = runShape(step.from.x - step.to.x, (step.t1 - clock) / 1000, step.v0, step.v1);
						assert.isAtMost(shape.vc, 18);
						assert.strictEqual(shape.v0, step.v0 ?? 0);
						assert.strictEqual(shape.v1, step.v1);
						clock = step.t1;
					}
					assert.strictEqual(clock, 1830);
					const chain = structuredClone(shooter);
					const first: Move = { ...run(0, 750, 38.5, 36.5), anim: "dribble", v1: entry };
					const cut: Move = {
						...run(750, 1000, 36.5, 35), anim: "dribble", v0: entry, v1: entry,
					};
					chain.moves.unshift(first, cut);
					chain.start = { ...first.from };
					// Idle dribbling before the first step can fund the entire chain.
					const delayed = structuredClone(chain);
					delayed.moves[0]!.t0 = 300;
					for (const boundary of ["catch", "possession", "move", "quiet", "flash"]) {
						const busy = structuredClone(delayed);
						const sequence = structuredClone(ball);
						const initial = busy.moves[0]!;
						if (boundary === "catch") {
							busy.acts.unshift(act(0, 300, "catch"));
						} else if (boundary === "quiet" || boundary === "flash") {
							busy.acts.unshift(act(0, 500, "catch", {
								[boundary]: true, jump: [0.1, 0.6, 1.4],
							}));
						} else if (boundary === "possession") {
							sequence[0]!.t0 = 300;
						} else {
							busy.moves.unshift(stand(0, 300, initial.from.x));
						}
						throughJumpers(new Map([[5, busy]]), sequence);
						assert.strictEqual(initial.t0, 300);
						const middle = busy.moves[busy.moves.indexOf(initial) + 1]!;
						assert.strictEqual(initial.t1, middle.t0);
						for (const leg of [initial, middle]) {
							const shape = runShape(leg.from.x - leg.to.x, (leg.t1 - leg.t0) / 1000, leg.v0, leg.v1);
							assert.isAtMost(shape.vc, 18);
							assert.strictEqual(shape.v1, entry);
						}
						const final = busy.moves[busy.moves.indexOf(initial) + 2]!;
						assert.strictEqual(middle.t1, final.t0);
						assert.isBelow(final.t0, 1000);
						assert.strictEqual(final.t1, 1830);
						const peak = runShape(13, (1830 - final.t0) / 1000, final.v0, final.v1);
						assert.strictEqual(peak.v0, entry);
						assert.isAtMost(peak.vc, 18);
						assert.isBelow(peak.vc, runShape(13, 0.83, entry, exit).vc);
					}
					assert.strictEqual(throughJumpers(new Map([[5, delayed]]), ball), 1);
					assert.isBelow(delayed.moves[0]!.t0, 300);
					assert.isAtLeast(delayed.moves[0]!.t0, 0);
					const blocked = structuredClone(chain);
					blocked.acts.unshift(act(500, 700, "catch"));
					throughJumpers(new Map([[5, blocked]]), ball);
					assert.deepEqual(blocked.moves.slice(0, 2), [first, cut]);
					assert.strictEqual(throughJumpers(new Map([[5, chain]]), ball), 1);
					assert.isBelow(first.t1, 750);
					assert.strictEqual(first.t1, cut.t0);
					assert.strictEqual(cut.t1, chain.moves[2]!.t0);
					assert.deepEqual(delayed.moves.slice(1), chain.moves.slice(1));
					assert.strictEqual(delayed.moves[0]!.t1, first.t1);
					const launch = delayed.moves[0]!;
					const ramp = runShape(2, (launch.t1 - launch.t0) / 1000, 0, launch.v1);
					assert.strictEqual(ramp.v1, entry);
					assert.isAtMost(ramp.vc, 18);
					assert.strictEqual(chain.moves[2]!.t1, 1830);
					for (const m of chain.moves.slice(0, 3)) {
						const shape = runShape(m.from.x - m.to.x, (m.t1 - m.t0) / 1000, m.v0, m.v1);
						assert.strictEqual(shape.v0, m.v0 ?? 0);
						assert.strictEqual(shape.v1, m.v1);
						assert.isAtMost(shape.vc, 18);
					}
					// The same cut with a real approach can use its spare time.
					const linked = structuredClone(shooter);
					const lead: Move = { ...run(0, 1000, 40, 35), anim: "dribble", v1: entry };
					linked.moves.unshift(lead);
					linked.start = { ...lead.from };
					const pinned = structuredClone(linked);
					pinned.acts.unshift(act(800, 1000, "catch"));
					throughJumpers(new Map([[5, pinned]]), ball);
					assert.strictEqual(pinned.moves[0]!.t1, 1000);
					assert.strictEqual(throughJumpers(new Map([[5, linked]]), ball), 1);
					const last = linked.moves[1]!;
					assert.isBelow(lead.t1, 1000);
					assert.strictEqual(last.t0, lead.t1);
					assert.strictEqual(last.t1, 1830);
					assert.strictEqual(last.v1, linked.moves[2]!.v0);
					const before = runShape(5, lead.t1 / 1000, 0, lead.v1);
					const after = runShape(distance, (1830 - last.t0) / 1000, last.v0, last.v1);
					assert.strictEqual(before.v1, entry);
					assert.strictEqual(after.v0, entry);
					assert.isAtMost(Math.max(before.vc, after.vc), 18);
				}
				const staged = shooter.moves[0]!;
				const peak = runShape(
					staged.from.x - staged.to.x, (pickup - 1000) / 1000, entry, staged.v1,
				).vc;
				if ((entry === 0 || entry === 5.7) && distance === 9 && pickup === 1634) {
					// Every measured exit at the normal start crosses this rotation.
					const defender = track([{
						...run(900, 1900, 28, 28), steady: true, v0: 14, v1: 14,
						from: { x: 28, y: 13 }, to: { x: 28, y: 27 },
					}]);
					defender.team = 1;
					defender.pid = 2;
					const guarded = structuredClone(shooter);
					if (entry) {
						guarded.moves.unshift({ ...run(0, 1000, 35, 31), anim: "dribble", v1: entry });
						guarded.start = { ...guarded.moves[0]!.from };
					}
					const pinned = structuredClone(guarded);
					pinned.acts.unshift(act(500, 1000, "catch"));
					const original = structuredClone(pinned.moves);
					assert.strictEqual(throughJumpers(new Map([[5, pinned], [2, defender]]), ball), 0);
					assert.deepEqual(pinned.moves, original);

					const defense = new Map([[5, guarded], [2, defender]]);
					assert.strictEqual(throughJumpers(defense, ball), 1);
					const attack = guarded.moves[entry ? 1 : 0]!;
					if (entry) {
						const incoming = guarded.moves[0]!;
						assert.strictEqual(incoming.t1, attack.t0);
						assert.strictEqual(incoming.v1, entry);
						assert.strictEqual(attack.v0, entry);
						assert.isAtMost(runShape(4, incoming.t1 / 1000, 0, entry).vc, 18);
					}
					assert.strictEqual(attack.v1, 4.5);
					assert.isBelow(attack.t0, 1000);
					assert.strictEqual(attack.t1, 1830);
					assert.strictEqual(attack.v1, guarded.moves[entry ? 2 : 1]!.v0);
					assert.isAtMost(runShape(distance, (1830 - attack.t0) / 1000, entry, attack.v1).vc, 18);
					for (let t = 900; t <= 1830; t++) {
						assert.isAbove(Math.hypot(spotAt(guarded, t).x - 28, spotAt(defender, t).y - 20), 1.5);
					}
				}
				if (entry === 0 && distance === 13) {
					const defender = track([{
						...run(600, 1600, 30, 30), steady: true, v0: 14, v1: 14,
						from: { x: 30, y: 13 }, to: { x: 30, y: 27 },
					}]);
					defender.team = 1;
					defender.pid = 2;
					const guarded = structuredClone(shooter);
					assert.strictEqual(throughJumpers(new Map([[5, guarded], [2, defender]]), ball), 1);
					const earlier = guarded.moves[0]!;
					assert.isAtLeast(earlier.t0, ball[0]!.t0);
					assert.strictEqual(earlier.v1, 4.5);
					for (let t = 600; t <= 1600; t++) {
						assert.isAbove(Math.hypot(spotAt(guarded, t).x - 30, spotAt(defender, t).y - 20), 1.5);
					}
					assert.strictEqual(earlier.t1, 1830);
					assert.isAtMost(runShape(distance, (1830 - earlier.t0) / 1000, 0, earlier.v1).vc, 18);
					// The first helper covers an immediate drive, the second a late one.
					const helpers = [600, 1100].map((center, i) => {
						const x = i === 0 ? 30.2 : 30.5;
						const help = track([{
							...run(center - 500, center + 500, x, x),
							steady: true, v0: 14, v1: 14,
							from: { x, y: 13 }, to: { x, y: 27 },
						}]);
						help.team = 1;
						help.pid = i + 2;
						return help;
					});
					const split = structuredClone(shooter);
					const defense = new Map([[5, split], [2, helpers[0]!], [3, helpers[1]!]]);
					assert.strictEqual(throughJumpers(defense, ball), 1);
					const step = split.moves[0]!;
					const reversed = structuredClone(shooter);
					throughJumpers(new Map([[5, reversed], [3, helpers[1]!], [2, helpers[0]!]]), ball);
					assert.deepEqual(reversed.moves, split.moves);
					assert.strictEqual(step.v1, 4.5);
					assert.isAbove(step.t0, ball[0]!.t0);
					assert.strictEqual(step.t1, 1830);
					assert.isAtMost(runShape(distance, (1830 - step.t0) / 1000, 0, step.v1).vc, 18);
					for (const help of helpers) {
						for (let t = 0; t <= 1830; t++) {
							const at = spotAt(help, t);
							assert.isAbove(Math.hypot(spotAt(split, t).x - at.x, at.y - 20), 1.5);
						}
					}
					for (const boundary of ["move", "catch", "possession"]) {
						const blocked = structuredClone(shooter);
						const first = blocked.moves[0]!;
						const sequence = structuredClone(ball);
						if (boundary === "move") {
							blocked.moves.unshift(stand(500, 1000, first.from.x));
						} else if (boundary === "catch") {
							blocked.acts.unshift(act(500, 1000, "catch"));
						} else {
							sequence[0]!.t0 = 1000;
						}
						assert.strictEqual(throughJumpers(new Map([[5, blocked]]), sequence), 1);
						assert.strictEqual(first.t0, 1000);
					}
				}
				assert.strictEqual(throughJumpers(tracks, ball), 1);
				const air = shooter.moves.find((m) => m.t0 === 1830)!;
				const drive = shooter.moves[0]!;
				assert.strictEqual(air.v0, exit);
				if (distance === 13 && entry === 0) {
					assert.isBelow(drive.t0, 1000);
					assert.isAtLeast(drive.t0, ball[0]!.t0);
				} else {
					assert.strictEqual(drive.t0, 1000);
				}
				assert.strictEqual(drive.t1, 1830);
				assert.strictEqual(drive.v1, air.v0);
				const stride = runShape(distance, (drive.t1 - drive.t0) / 1000, drive.v0, drive.v1);
				assert.strictEqual(stride.v0, entry);
				assert.strictEqual(stride.v1, air.v0);
				assert.strictEqual(ball[1]!.t0, pickup);
				if (distance === 13 && entry > 0) {
					assert.isBelow(stride.vc, peak);
					// No measured exit fits the cap. Minimize peak speed over
					// the full stride instead of rushing to stop at pickup.
					for (const speed of [4.5, 3.8, 2.6, 1.5, 0.9]) {
						assert.isAtMost(stride.vc, runShape(distance, 0.83, entry, speed).vc);
					}
				} else {
					assert.isAtMost(stride.vc, 18);
				}
				reference ??= shooter;
				for (const t of [1500, 1700, pickup, 1830, 2100]) {
					assert.closeTo(spotAt(shooter, t).x, spotAt(reference, t).x, 1e-6);
				}
			}
		});
	}

	test("the drive average does not cap a feasible pull-up after the gather cutoff", () => {
		let reference: Track | undefined;
		for (const pickup of [1633, 1634]) {
			const shooter = track(
				[
					{ ...run(500, pickup, 26, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughPullUps(tracks, ball), pickup <= 1633 ? 1 : 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const plant = shooter.moves.find((m) => m.t0 === 1700)!;
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			assert.strictEqual(plant.v0, 4.8);
			assert.strictEqual(plant.v1, air.v0);
			assert.strictEqual(air.v0, 4.5);
			assert.strictEqual(ball[1]!.t0, pickup);
			reference ??= shooter;
			for (const t of [1500, 1700, pickup, 1830, 2100]) {
				assert.closeTo(spotAt(shooter, t).x, spotAt(reference, t).x, 1e-6);
			}
		}
	});

	test("late pickup keeps the measured braking stride across the plant", () => {
		let reference: Track | undefined;
		for (const pickup of [1699, 1700, 1701, 1733, 1734]) {
			const shooter = track(
				[
					{ ...run(0, pickup, 38, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.38, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughPullUps(tracks, ball), pickup <= 1733 ? 1 : 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const plant = shooter.moves.find((m) => m.t0 === 1700)!;
			const air = shooter.moves.find((m) => m.t0 === 1930)!;
			assert.strictEqual(plant.v0, 4.8);
			assert.strictEqual(plant.v1, air.v0);
			assert.strictEqual(ball[1]!.t0, pickup);
			reference ??= shooter;
			for (const t of [1500, 1700, pickup, 1930, 2100]) {
				assert.closeTo(spotAt(shooter, t).x, spotAt(reference, t).x, 1e-6);
			}
		}
	});

	test("a pull-up cannot retime a clear drive through a crossing defender", () => {
		const shooter = track(
			[{ ...run(500, 1750, 38, 22), anim: "dribble" }, stand(1750, 4000, 22)],
			[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
		);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "hold", t0: 1750, pid: 1, style: "hold" },
			{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
		];
		const quick = track([
			stand(0, 1500, 25),
			{ ...run(1500, 1750, 25, 22), anim: "dribble" },
			stand(1750, 4000, 22),
		], structuredClone(shooter.acts));
		const direct = structuredClone(quick);
		assert.strictEqual(throughJumpers(new Map([[1, direct]]), ball), 1);
		const crossing = track([
			{ ...run(1400, 1800, 22.8, 22.8), steady: true, v0: 18, v1: 18,
				from: { x: 22.8, y: 16.4 }, to: { x: 22.8, y: 23.6 } },
		]);
		crossing.pid = 2;
		crossing.team = 1;
		const eased = structuredClone(quick);
		eased.moves[1]!.steady = true;
		assert.strictEqual(throughJumpers(new Map([[1, quick], [2, crossing]]), ball), 1);
		const gapAtCrossing = (p: Track) => Math.min(...Array.from({ length: 401 }, (_, i) =>
			Math.hypot(spotAt(p, 1400 + i).x - 22.8, spotAt(crossing, 1400 + i).y - 20),
		));
		assert.isBelow(gapAtCrossing(direct), 1.5);
		assert.isAbove(gapAtCrossing(quick), 1.5);
		assert.isAbove(quick.moves[1]!.t0, 1500);
		assert.strictEqual(throughJumpers(new Map([[1, eased], [2, crossing]]), ball), 1);
		assert.isAbove(gapAtCrossing(eased), 1.5);
		assert.isAbove(eased.moves[1]!.t0, 1500);
		const free = structuredClone(shooter);
		assert.strictEqual(throughJumpers(new Map([[1, free]]), ball), 1);
		const x = spotAt(free, 700).x;
		const defender = track([
			{ ...run(100, 1300, x, x), steady: true, v0: 10, v1: 10, from: { x, y: 14 }, to: { x, y: 26 } },
		]);
		defender.pid = 2;
		defender.team = 1;
		assert.closeTo(spotAt(defender, 700).y, spotAt(free, 700).y, 1e-6);
		const edge = structuredClone(defender);
		edge.start.x = edge.moves[0]!.from.x = edge.moves[0]!.to.x = x + 1.9;
		const guarded = structuredClone(shooter);
		assert.strictEqual(throughJumpers(new Map([[1, guarded], [2, edge]]), ball), 1);
		assert.isBelow(guarded.moves[0]!.t0, free.moves[0]!.t0);
		const gap = (player: Track) => Math.min(...Array.from({ length: 1201 }, (_, i) =>
			Math.hypot(spotAt(player, 100 + i).x - edge.start.x, spotAt(edge, 100 + i).y - 20),
		));
		assert.isBelow(gap(free), 1.5);
		assert.isAbove(gap(guarded), 1.5);
		assert.strictEqual(guarded.moves[0]!.v1, 5.7);
		assert.strictEqual(guarded.moves[0]!.t1, free.moves[0]!.t1);
		assert.deepEqual(guarded.moves.slice(1), free.moves.slice(1));
		const patientDrive = track([
			{ ...run(0, 1750, 32, 22), anim: "dribble" },
			stand(1750, 4000, 22),
		], structuredClone(shooter.acts));
		const baseline = structuredClone(patientDrive);
		assert.strictEqual(throughJumpers(new Map([[1, baseline]]), ball), 1);
		const front = structuredClone(defender);
		front.start.x = front.moves[0]!.from.x = front.moves[0]!.to.x = spotAt(baseline, 700).x - 1;
		const separation = (p: Track) => Math.min(...Array.from({ length: 1201 }, (_, i) =>
			Math.hypot(spotAt(p, 100 + i).x - front.start.x, spotAt(front, 100 + i).y - 20),
		));
		assert.isBelow(separation(baseline), 1.5);
		const trapped = structuredClone(patientDrive);
		assert.strictEqual(throughJumpers(new Map([[1, patientDrive], [2, front]]), ball), 1);
		assert.isAbove(separation(patientDrive), 1.5);
		assert.isAbove(patientDrive.moves[0]!.t0, 0);
		assert.deepEqual(patientDrive.moves.slice(1), baseline.moves.slice(1));
		const easedDrive = structuredClone(trapped);
		easedDrive.moves[0]!.steady = true;
		assert.strictEqual(throughJumpers(new Map([[1, easedDrive], [2, front]]), ball), 1);
		assert.isAbove(separation(easedDrive), 1.5);
		assert.isAbove(easedDrive.moves[0]!.t0, 0);
		assert.deepEqual(easedDrive.moves.slice(1), baseline.moves.slice(1));
		for (const stride of [eased.moves[1]!, easedDrive.moves[0]!]) {
			assert.strictEqual(stride.steady, true);
			const distance = stride.from.x - stride.to.x;
			const shape = evenShape(distance, (stride.t1 - stride.t0) / 1000, 0, stride.v1);
			assert.isAtMost(shape.vc, 18);
		}
		const pressure = track([
			{ ...run(0, 200, 32, 32), steady: true, v0: 18, v1: 18,
				from: { x: 32, y: 18.2 }, to: { x: 32, y: 21.8 } },
		]);
		pressure.pid = 3;
		pressure.team = 1;
		const unchanged = structuredClone(trapped.moves);
		assert.strictEqual(throughJumpers(new Map([[1, trapped], [2, front], [3, pressure]]), ball), 0);
		assert.deepEqual(trapped.moves, unchanged);
		const rolling = track([
			{ ...run(0, 700, 36, 32), anim: "dribble", v1: 5.7 },
			{ ...run(700, 1750, 32, 22), anim: "dribble", v0: 5.7 },
			stand(1750, 4000, 22),
		], structuredClone(shooter.acts));
		const open = structuredClone(rolling);
		const delayed = structuredClone(rolling);
		delayed.moves[0]!.t0 = 450;
		delayed.start.y = delayed.moves[0]!.from.y = 22;
		const early = structuredClone(delayed);
		const beforeRotation = structuredClone(delayed);
		assert.strictEqual(throughJumpers(new Map([[1, early]]), ball), 1);
		const atCut = spotAt(early, 400);
		const rotation = track([
			{ ...run(0, 800, atCut.x, atCut.x), steady: true, v0: 18, v1: 18,
				from: { x: atCut.x, y: atCut.y - 7.2 }, to: { x: atCut.x, y: atCut.y + 7.2 } },
		]);
		rotation.pid = 2;
		rotation.team = 1;
		const minGap = (player: Track) => Math.min(...Array.from({ length: 801 }, (_, t) => {
			const a = spotAt(player, t);
			const d = spotAt(rotation, t);
			return Math.hypot(a.x - d.x, a.y - d.y);
		}));
		assert.isBelow(minGap(early), 1.5);
		assert.isAbove(minGap(delayed), 1.5);
		assert.strictEqual(throughJumpers(new Map([[1, delayed], [2, rotation]]), ball), 1);
		assert.isAbove(minGap(delayed), 1.5);
		assert.deepEqual(delayed.moves.slice(1), early.moves.slice(1));
		// A slightly wider rotation leaves time to go after the defender.
		for (const offset of [1.1, 0.8]) {
			const patient = structuredClone(beforeRotation);
			rotation.start.x = rotation.moves[0]!.from.x = rotation.moves[0]!.to.x = atCut.x - offset;
			assert.isBelow(minGap(early), 1.5);
			assert.strictEqual(throughJumpers(new Map([[1, patient], [2, rotation]]), ball), 1);
			assert.isAbove(minGap(patient), 1.5);
			const firstStep = patient.moves[0]!;
			const peak = runShape(Math.hypot(4, 2), (firstStep.t1 - firstStep.t0) / 1000, 0, firstStep.v1).vc;
			assert.isAtMost(peak, 18);
			assert.deepEqual(patient.moves.slice(1), early.moves.slice(1));
		}
		assert.strictEqual(throughJumpers(new Map([[1, open]]), ball), 1);
		const cross = spotAt(open, 1050).x + 1.9;
		const help = track([
			{ ...run(450, 1650, cross, cross), steady: true, v0: 10, v1: 10,
				from: { x: cross, y: 14 }, to: { x: cross, y: 26 } },
		]);
		help.pid = 2;
		help.team = 1;
		const split = structuredClone(rolling);
		split.start.x = 35;
		split.moves.splice(0, 1,
			{ ...run(0, 350, 35, 33.5), anim: "dribble" },
			{ ...run(350, 700, 33.5, 32), anim: "dribble", v0: 5.7, v1: 5.7 },
		);
		const marked = structuredClone(split);
		marked.moves[0]!.v1 = 5.7;
		for (const player of [marked, split]) {
			assert.strictEqual(throughJumpers(new Map([[1, player], [2, help]]), ball), 1);
			assert.isBelow(player.moves[2]!.t0, 700);
			const incoming = (spotAt(player, 349).x - spotAt(player, 350).x) * 1000;
			const outgoing = (spotAt(player, 350).x - spotAt(player, 351).x) * 1000;
			assert.closeTo(incoming, outgoing, 0.01);
			assert.strictEqual(player.moves[0]!.v1, player.moves[1]!.v0);
		}
		assert.deepEqual(split.moves, marked.moves);
		const inherited = structuredClone(rolling);
		delete inherited.moves[1]!.v0;
		assert.strictEqual(throughJumpers(new Map([[1, inherited], [2, help]]), ball), 1);
		assert.strictEqual(throughJumpers(new Map([[1, rolling], [2, help]]), ball), 1);
		assert.deepEqual(inherited.moves, rolling.moves);
		assert.isBelow(rolling.moves[1]!.t0, open.moves[1]!.t0);
		assert.strictEqual(rolling.moves[0]!.t1, rolling.moves[1]!.t0);
		assert.strictEqual(rolling.moves[0]!.v1, rolling.moves[1]!.v0);
		assert.deepEqual(rolling.moves.slice(2), open.moves.slice(2));
		const clearance = (player: Track, guard = help) => Math.min(...Array.from({ length: 1201 }, (_, i) =>
			Math.hypot(spotAt(player, 450 + i).x - guard.start.x, spotAt(guard, 450 + i).y - spotAt(player, 450 + i).y),
		));
		assert.isBelow(clearance(open), 1.5);
		assert.isAbove(clearance(rolling), 1.5);
		for (const [steady, leadSteady] of [[false, false], [true, false], [false, true], [true, true]] as const) {
			const cut = steady ? 29 : 28;
			const moving = track([
				{ ...run(0, 700, cut + 4, cut), steady: leadSteady, anim: "dribble", v1: 5.7 },
				{ ...run(700, 1750, cut, 22), steady, anim: "dribble", v0: 5.7 },
				stand(1750, 4000, 22),
			], structuredClone(shooter.acts));
			const clearLane = structuredClone(moving);
			assert.strictEqual(throughJumpers(new Map([[1, clearLane]]), ball), 1);
			const ahead = structuredClone(help);
			const line = spotAt(clearLane, 1050).x - 1.4;
			ahead.start.x = ahead.moves[0]!.from.x = ahead.moves[0]!.to.x = line;
			const received = structuredClone(moving);
			received.moves[0]!.v0 = 5.6;
			assert.strictEqual(throughJumpers(new Map([[1, received], [2, ahead]]), ball), 1);
			assert.isAbove(clearance(received, ahead), 1.5);
			const cutTime = received.moves[1]!.t0;
			assert.isAbove(cutTime, 700);
			assert.strictEqual(received.moves[0]!.t0, 0);
			assert.strictEqual(received.moves[0]!.v0, 5.6);
			assert.isAtMost(runShape(4, cutTime / 1000, 5.6, 5.7).vc, 18);
			assert.deepEqual(received.moves.slice(2), clearLane.moves.slice(2));
			assert.closeTo((spotAt(received, cutTime - 0.1).x - spotAt(received, cutTime).x) * 10000, 5.7, 0.01);
			assert.isBelow(clearance(clearLane, ahead), 1.5);
			const outgoingOnly = structuredClone(moving);
			delete outgoingOnly.moves[0]!.v1;
			assert.strictEqual(throughJumpers(new Map([[1, outgoingOnly], [2, ahead]]), ball), 1);
			const carried = structuredClone(moving);
			delete carried.moves[1]!.v0;
			assert.strictEqual(throughJumpers(new Map([[1, carried], [2, ahead]]), ball), 1);
			const join = carried.moves[1]!.t0;
			const speed = (spotAt(carried, join).x - spotAt(carried, join + 0.1).x) * 10000;
			assert.closeTo(speed, 5.7, 0.01);
			assert.strictEqual(throughJumpers(new Map([[1, moving], [2, ahead]]), ball), 1);
			assert.isAbove(clearance(moving, ahead), 1.5);
			assert.deepEqual(outgoingOnly.moves, moving.moves);
			assert.deepEqual(carried.moves, moving.moves);
			const at = moving.moves[1]!.t0;
			const incoming = (spotAt(moving, at - 0.1).x - spotAt(moving, at).x) * 10000;
			const outgoing = (spotAt(moving, at).x - spotAt(moving, at + 0.1).x) * 10000;
			assert.closeTo(incoming, outgoing, 0.01);
			assert.strictEqual(moving.moves[0]!.steady, leadSteady);
			assert.strictEqual(moving.moves[1]!.steady, steady);
			assert.strictEqual(moving.moves[0]!.v1, 5.7);
			assert.isAbove(moving.moves[1]!.t0, 700);
			assert.strictEqual(moving.moves[0]!.t1, moving.moves[1]!.t0);
			assert.strictEqual(moving.moves[0]!.v1, moving.moves[1]!.v0);
			assert.deepEqual(moving.moves.slice(2), clearLane.moves.slice(2));
		}
		// Wait out the first rotation but reach the cut before the second.
		const both = structuredClone(beforeRotation);
		rotation.pid = 3;
		const second = structuredClone(help);
		second.start.x = second.moves[0]!.from.x = second.moves[0]!.to.x = cross + 0.4;
		const traffic = new Map([[1, both], [2, second], [3, rotation]]);
		assert.strictEqual(throughJumpers(traffic, ball), 1);
		assert.isAbove(both.moves[0]!.t0, early.moves[0]!.t0);
		assert.isBelow(both.moves[1]!.t0, early.moves[1]!.t0);
		assert.strictEqual(both.moves[0]!.t1, both.moves[1]!.t0);
		assert.strictEqual(both.moves[0]!.v1, both.moves[1]!.v0);
		assert.isAbove(minGap(both), 1.5);
		assert.isAbove(clearance(both, second), 1.5);
		assert.deepEqual(both.moves.slice(2), early.moves.slice(2));
		for (let t = 100; t <= 1300; t++) {
			const at = spotAt(defender, t);
			assert.isAbove(Math.hypot(spotAt(shooter, t).x - x, at.y - 20), 1.5);
		}
		const original = structuredClone(shooter.moves);
		const tracks = new Map([[1, shooter], [2, defender]]);
		assert.strictEqual(throughJumpers(tracks, ball), 0);
		assert.deepEqual(shooter.moves, original);
		defender.team = shooter.team;
		assert.strictEqual(throughJumpers(tracks, ball), 1);
		assert.deepEqual(shooter.moves, free.moves);
	});

	test("a rotating defender crosses the recovery run after a clear landing", () => {
		const pickup = 1634;
		const shooter = track(
			[
				{ ...run(0, pickup, 38, 22), anim: "dribble" },
				stand(pickup, 2820, 22),
				run(2820, 4000, 22, 10),
			],
			[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
		);
		shooter.pid = 5;
		const tracks = new Map([[5, shooter]]);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
			{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 2950,
				from: { pid: 5 },
				to: { x: 5.25, y: 25, z: 10 },
			},
		];
		const free = structuredClone(shooter);
		assert.strictEqual(throughJumpers(new Map([[5, free]]), ball), 1);
		const x = spotAt(free, 3100).x;
		const defender = track([{
			...run(2600, 3600, x, x),
			from: { x, y: 14 }, to: { x, y: 26 },
			steady: true, v0: 12, v1: 12,
		}]);
		defender.pid = 2;
		defender.team = 1;
		tracks.set(2, defender);
		assert.strictEqual(throughJumpers(tracks, ball), 1);
		assert.strictEqual(free.moves.find(m => m.t0 === 1830)!.v0, 4.5);
		assert.strictEqual(shooter.moves.find(m => m.t0 === 1830)!.v0, 0.9);
		assert.closeTo(spotAt(defender, 3100).y, spotAt(free, 3100).y, 1e-6);
		for (let t = 2600; t <= 3600; t++) {
			const d = spotAt(defender, t);
			assert.isAtLeast(Math.hypot(spotAt(shooter, t).x - d.x, 20 - d.y), 1.5);
		}
		assert.strictEqual(shooter.moves.at(-1)!.t0, 2820);
		assert.deepEqual(shooter.moves.at(-1)!.to, { x: 10, y: 20 });
	});

	test("a trailing defender can force a shorter plant without cancelling the pull-up", () => {
		const pickup = 1634;
		const shooter = track(
			[
				{ ...run(0, pickup, 38, 22), anim: "dribble" },
				stand(pickup, 4000, 22),
			],
			[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
		);
		shooter.pid = 5;
		const tracks = new Map([[5, shooter]]);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
			{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 2950,
				from: { pid: 5 },
				to: { x: 5.25, y: 25, z: 10 },
			},
		];
		const defender = track([{
			...run(1000, 2000, 28, 22.3),
			from: { x: 28, y: 15 }, to: { x: 22.3, y: 25 },
			steady: true, v0: Math.hypot(5.7, 10), v1: Math.hypot(5.7, 10),
		}]);
		defender.pid = 2;
		defender.team = 1;
		const free = structuredClone(shooter);
		assert.strictEqual(throughJumpers(new Map([[5, free]]), ball), 1);
		assert.strictEqual(free.moves.find(m => m.t0 === 1830)!.v0, 4.5);
		assert.isBelow(spotAt(defender, 1500).x - spotAt(free, 1500).x, 1.5);
		tracks.set(2, defender);
		assert.strictEqual(throughJumpers(tracks, ball), 1);
		const air = shooter.moves.find(m => m.t0 === 1830)!;
		assert.strictEqual(air.v0, 3.8);
		for (let t = 1000; t <= 2000; t++) {
			const d = spotAt(defender, t);
			assert.isAtLeast(Math.hypot(spotAt(shooter, t).x - d.x, 20 - d.y), 1.5);
		}
	});

	test("a defender in the landing path shortens pull-up drift", () => {
		// Cover flight, braking and a late closeout after the shooter stops.
		for (const [x, speed, start] of [
			[19, 1.5, 0],
			[17.7, 3.8, 0],
			[19, 1.5, 2800],
			[19, 4.5, 4000],
		] as const) {
			const pickup = 1634;
			const shooter = track(
				[
					{ ...run(0, pickup, 38, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const defender = track(start
				? [stand(0, start, 14), run(start, start + 500, 14, x)]
				: [stand(0, 4000, x)]);
			defender.pid = 2;
			defender.team = 1;
			tracks.set(2, defender);
			throughPullUps(tracks, ball);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const air = shooter.moves.find(m => m.t0 === 1830)!;
			assert.isAtLeast(spotAt(shooter, 3300).x - spotAt(defender, 3300).x, 1.5);
			assert.strictEqual(air.v0, speed);
		}
	});

	test("a provisional stop does not cap drift on a moving pull-up", () => {
		// Same upper-decile SportVU drift draw on either side of the
		// last pickup that fits a separate stop before takeoff.
		for (const pickup of [1633, 1634]) {
			const shooter = track(
				[
					{ ...run(0, pickup, 38, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			shooter.pid = 5;
			const tracks = new Map([[5, shooter]]);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 5, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 5, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 5 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			assert.strictEqual(throughPullUps(tracks, ball), pickup === 1633 ? 1 : 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const plant = shooter.moves.find((m) => m.t0 === 1700)!;
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			checkRamp(shooter, shooter.moves.find((m) => m.t0 === air.t1)!);
			assert.strictEqual(plant.v0, 4.8);
			assert.strictEqual(plant.v1, air.v0);
			assert.strictEqual(air.v0, 4.5);
			assert.closeTo(spotAt(shooter, 2100).x, 22 - 4.5 * 0.27, 1e-6);

			// The next run was staged before the landing brake existed.
			// Match its entry to the actual exit, including a full stop.
			for (const [start, target] of [
				[2520, 10],
				[2720, 10],
				[2820, 10],
				[2820, 33], // Drifting away adds distance to the transition run.
				[2520, 16], // Landing shortens a paced exit below both endpoint speeds.
				[2520, 19.2], // Full drift would overshoot and reverse.
			] as const) {
				const follow = track(
					[
						{ ...run(0, pickup, 38, 22), anim: "dribble" },
						stand(pickup, start, 22),
						target === 16
							? { ...run(start, 4000, 22, target), steady: true, v0: 3, v1: 2.6 }
							: { ...run(start, 4000, 22, target), v0: 6 },
					],
					shooter.acts,
				);
				follow.pid = 5;
				const next = new Map([[5, follow]]);
				throughPullUps(next, ball);
				assert.strictEqual(throughJumpers(next, ball), 1);
				const brake = follow.moves.find((m) => m.t0 === 2420)!;
				const exit = follow.moves.at(-1)!;
				checkRamp(follow, brake);
				assert.strictEqual(exit.v0, brake.v1);
				assert.deepEqual(exit.from, brake.to);
				assert.strictEqual(exit.t0, start);
				if (target === 33) {
					assert.strictEqual(brake.v0, 3.8);
					const duration = (exit.t1 - exit.t0) / 1000;
					assert.isAtMost(runShape(target - 22, duration, 6).vc, 18);
					assert.isAtMost(runShape(target - exit.from.x, duration, exit.v0).vc, 18);
					continue;
				}
				assert.isAbove(exit.from.x, target);
				if (target === 16) {
					const duration = (exit.t1 - exit.t0) / 1000;
					const shape = (exit.steady ? evenShape : runShape)(
						exit.from.x - exit.to.x, duration, exit.v0, exit.v1,
					);
					assert.closeTo(paceAlong(shape, 0), brake.v1!, 1e-6);
					assert.closeTo(paceAlong(shape, duration), 2.6, 1e-6);
				}
				if (target === 10) {
					assert.strictEqual(exit.v0, start === 2520 ? 3 : 0);
				}
			}

			// Full drift crosses the baseline. Both pickup paths should
			// keep the fastest measured drift that fits, including braking.
			// Launching later forces the direct gather on the late pickup.
			for (const start of pickup === 1634 ? [0, 500] : [0]) {
				for (const [x, speed] of [
					[3.5, 2.6],
					// The later start needs more than TOP_RUN to reach 1.5.
					[2.5, start === 500 ? 0.9 : 1.5],
					[1.4, 0],
				] as const) {
					const edge = track(
						[
							{ ...run(start, pickup, x + 16, x), anim: "dribble" },
							stand(pickup, 4000, x),
						],
						shooter.acts,
					);
					edge.pid = 5;
					for (const m of edge.moves) {
						m.from.y = m.to.y = 10;
					}
					edge.start = { ...edge.moves[0]!.from };
					const nearLine = new Map([[5, edge]]);
					throughPullUps(nearLine, ball);
					const before = structuredClone(edge.moves);
					if (speed === 0) {
						assert.strictEqual(throughJumpers(nearLine, ball), 0);
						assert.deepEqual(edge.moves, before);
						continue;
					}
					assert.strictEqual(throughJumpers(nearLine, ball), 1);
					const flight = edge.moves.find((m) => m.t0 === 1830)!;
					assert.strictEqual(flight.v0, speed);
					assert.strictEqual(edge.moves.find((m) => m.t1 === 1830)!.v1, speed);
					assert.closeTo(spotAt(edge, 2100).x, x - speed * 0.27, 1e-6);
					assert.isAtLeast(spotAt(edge, 3000).x, 1);
				}
			}
		}
	});

	test("a short lateral push carries its heading into flight after a planted drive", () => {
		for (const [side, anim] of [
			[-1, "dribble"], [1, "dribble"],
			[-1, "run"], [1, "run"],
			[-1, "walk"], [1, "walk"],
		] as const) {
			const pickup = 1730;
			const cut = { x: 22, y: 20 - side * 0.15 };
			const shooter = track(
				[
					{ ...run(0, pickup, 38, 22), to: cut, anim: "dribble", v1: 0 },
					{ ...run(pickup, 1830, 22, 22), from: cut, anim, v0: 0 },
					stand(1830, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const tracks = new Map([[1, shooter]]);
			assert.strictEqual(throughPullUps(tracks, ball), 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const push = shooter.moves[1]!;
			const air = shooter.moves[2]!;
			assert.strictEqual(push.v0, 0);
			assert.strictEqual(push.v1, air.v0);
			assert.strictEqual(air.t0, 1830);
			assert.deepEqual(push.to, air.from);
			assert.strictEqual(air.to.x, air.from.x);
			assert.isAbove(side * (air.to.y - air.from.y), 0);
		}
	});

	test("straight route markers preserve pull-up timing and entry pace", () => {
		for (const pickup of [1650, 1700, 1750]) {
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
			];
			const fit = (moves: Move[], defender?: Track, prior?: Act) => {
				const shooter = track([...moves, stand(pickup, 4000, 22)],
					[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })]);
				if (prior) {
					shooter.acts.unshift(prior);
				}
				const tracks = new Map([[1, shooter]]);
				if (defender) {
					tracks.set(2, defender);
				}
				throughPullUps(tracks, ball);
				assert.strictEqual(throughJumpers(tracks, ball), 1);
				return shooter.moves;
			};
			for (const v0 of [undefined, 0, 4.8, 5.7]) {
				const direct = fit([{ ...run(500, pickup, 38, 22), anim: "dribble", v0 }]);
				assert.strictEqual(direct[0]!.v0, v0);
				if (pickup === 1650 || v0) {
					assert.strictEqual(direct[0]!.t0, 500);
				}
				// A moving start pins the clock. Filling the missing arrival
				// still reduces the peak on the rushed eight-foot approach.
				if (v0 === 5.7) {
					const x = 22 + (pickup - 1500) * 5.7 / 1000;
					const split: Move[] = [
						{ ...run(500, 1100, 38, 30), anim: "dribble", v0 },
						{ ...run(1100, 1500, 30, x), anim: "dribble", v0, v1: 5.7 },
						{ ...run(1500, pickup, x, 22), anim: "dribble", v0 },
					];
					// Borrow from the final run without moving takeoff or
					// losing the cut pace, with either endpoint encoding.
					// Possession can pin a launch from rest just as tightly.
					for (const [cut, initial, start] of [
						[1050, v0, 500], [1100, v0, 500], [1050, 0, 500],
						// A late cut can rush the final stride even in an open lane.
						[1210, v0, 500],
						// The shorter clock leaves a fit between traffic probes.
						[1050, v0, 630],
					] as const) {
						ball[0]!.t0 = initial ? 0 : 500;
						split[0]!.t0 = start;
						split[0]!.v0 = initial;
						split[0]!.t1 = cut;
						split[1]!.t0 = cut;
						const partial = fit(structuredClone(split));
						if (cut === 1210) {
							const afterCatch = fit(structuredClone(split), undefined, act(0, 500, "catch"));
							assert.deepEqual(afterCatch, partial);
						}
						const marked = structuredClone(split);
						marked[0]!.v1 = v0;
						if (cut === 1100) {
							// Cross either stride at the measured quick closeout median.
							for (const [crossing, at, lane] of [
								[0.64, 1150, 34], [1.03, 1210, 34],
								[1.65, 1150, 26], [1.65, 1210, 26],
							] as const) {
								const defender: Track = {
									...track([{
										...run(0, 2000, lane, lane),
										from: { x: lane, y: 20 - crossing * 7.9 },
										to: { x: lane, y: 20 + (2 - crossing) * 7.9 },
										v0: 7.9, v1: 7.9,
									}]),
									pid: 2, team: 1,
								};
								const covered = structuredClone(marked);
								covered[0]!.t1 = covered[1]!.t0 = at;
								const handler = track(fit(covered, defender));
								assert.strictEqual(handler.moves[0]!.t1, handler.moves[1]!.t0);
								assert.strictEqual(handler.moves[1]!.t1, 1830);
								for (const leg of handler.moves.slice(0, 2)) {
									const seconds = (leg.t1 - leg.t0) / 1000;
									assert.isAtMost(runShape(8, seconds, leg.v0, leg.v1).vc, 18);
								}
								let gap = Infinity;
								for (let t = 500; t <= 1830; t++) {
									gap = Math.min(gap, Math.hypot(
										spotAt(handler, t).x - lane, spotAt(defender, t).y - 20,
									));
								}
								assert.isAtLeast(gap, 1.5);
							}
						}
						assert.deepEqual(partial, fit(marked));
						const [lead, stride] = partial;
						assert.strictEqual(lead!.v0, initial);
						assert.strictEqual(lead!.t0, start);
						assert.strictEqual(lead!.t1, stride!.t0);
						assert.strictEqual(stride!.t1, 1830);
						assert.strictEqual(lead!.v1, v0);
						assert.strictEqual(stride!.v0, v0);
						for (const leg of [lead!, stride!]) {
							const seconds = (leg.t1 - leg.t0) / 1000;
							assert.isAtMost(runShape(8, seconds, leg.v0, leg.v1).vc, 18);
						}
					}
					ball[0]!.t0 = 0;
					assert.isBelow(runShape(8, 0.6, v0, v0).vc, runShape(8, 0.6, v0).vc);
				}
				// Include markers just before the 400 ms approach lookback.
				for (const waypoint of [1350, 1400, 1429, 1430, 1500, 1550]) {
					const x = 22 + (pickup - waypoint) * 5.7 / 1000;
					const split: Move[] = [
						{ ...run(500, waypoint, 38, x), anim: "dribble", v0, v1: 5.7 },
						{ ...run(waypoint, pickup, x, 22), anim: "dribble", v0: 5.7 },
					];
					assert.deepEqual(fit(structuredClone(split)), direct);
					if (!v0) {
						continue;
					}
					for (const y of [18, 22]) {
						const cut: Move = {
							...run(0, 500, 41, 38), from: { x: 41, y },
							anim: "dribble", v1: v0,
						};
						const continuous = fit([
							{ ...cut }, { ...run(500, pickup, 38, 22), anim: "dribble", v0 },
						]);
						assert.deepEqual(continuous[0], cut);
						assert.deepEqual(fit([cut, ...structuredClone(split)]), continuous);
					}
				}
			}
		}
	});

	test("a continuous drive brakes across waypoints on either side of pickup", () => {
		for (const [waypoint, arrival, pickup, extra, launch = 0] of [
			[1600, 1830, 1400, false, 500], [1750, 1830, 1450, true, 500],
			[1550, 1750, 1750, false, 500], [1650, 1750, 1750, false, 300],
			[1550, 1750, 1750, true, 500], [1650, 1750, 1750, true, 300],
			[1485, 1750, 1750, true, 300], [1485, 1750, 1750, true, 500],
			// The final bounce returns exactly at the route marker.
			[1750, 1830, 1750], [1700, 1830, 1700], [1500, 1830, 1500],
			[1490, 1750, 1750, true], [1499, 1750, 1750, true],
			[1450, 1750, 1750], [1490, 1750, 1750], [1499, 1750, 1750],
			[1500, 1750, 1750], [1550, 1750, 1750],
			[1600, 1750, 1750], [1650, 1750, 1750],
			// The last bounce can return after the run ends, up to takeoff.
			[1500, 1650, 1699, false, 500], [1550, 1650, 1699, true, 500],
			[1500, 1700, 1750, false, 500], [1650, 1700, 1830, true, 500],
			[1500, 1700, 1750], [1650, 1700, 1830], [1600, 1830, 1830],
			// Pickup during the final moving stride must not truncate braking.
			[1500, 1830, 1700], [1550, 1830, 1750], [1650, 1830, 1829],
			[1500, 1830, 1830],
			// A straight route marker after pickup must not restart the stride.
			[1600, 1830, 1400], [1750, 1830, 1450, true],
			[1600, 1830, 1500], [1750, 1830, 1500, true],
			[1750, 1830, 1700], [1750, 1830, 1700, true],
			[1770, 1830, 1750], [1800, 1830, 1750, true],
			[1650, 1830, 1750, true], [1600, 1700, 1830, true],
		] as const) {
			const x = 22 + (arrival - waypoint) * 5.7 / 1000;
			const marker = Math.min(1500, waypoint - 50);
			const start = 22 + (arrival - marker) * 5.7 / 1000;
			const approach: Move[] = extra ? [
				{ ...run(launch, marker, 38, start), anim: "dribble", v1: 5.7 },
				{ ...run(marker, waypoint, start, x), anim: "dribble", v0: 5.7, v1: 5.7 },
			] : [{ ...run(launch, waypoint, 38, x), anim: "dribble", v1: 5.7 }];
			const shooter = track(
				[
					...approach,
					{ ...run(waypoint, arrival, x, 22), anim: "dribble", v0: 5.7 },
					stand(arrival, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			if (extra) {
				shooter.acts.unshift(act(1100, 2150, "shoot", { quiet: true, jump: [0.1, 0.6, 1.4] }));
			}
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const tracks = new Map([[1, shooter]]);
			assert.strictEqual(throughPullUps(tracks, ball), 0);
			if (waypoint > 1500) {
				const caught = structuredClone(shooter);
				caught.acts.unshift(act(800, 1000, "catch"));
				const atCatch = spotAt(caught, 1000);
				const received: BallSeg[] = [
					{ kind: "fly", t0: 600, t1: 1000, from: { pid: 2 }, to: { pid: 1 } },
					{ kind: "hold", t0: 1000, pid: 1, style: "dribble" },
					...ball.slice(1),
				];
				assert.strictEqual(throughJumpers(new Map([[1, caught]]), received), 1);
				assert.deepEqual(spotAt(caught, 1000), atCatch);
			}
			if (extra) {
				const blocked = structuredClone(shooter);
				blocked.moves.at(-1)!.t1 = 2300;
				blocked.moves.push(run(2300, 4000, 22, 28));
				const before = structuredClone(blocked.moves);
				assert.strictEqual(throughJumpers(new Map([[1, blocked]]), ball), 0);
				assert.deepEqual(blocked.moves, before);
			}
			// A straight route can omit either speed or leave all joins unmarked.
			const variants: Track[] = [];
			const unmarked = structuredClone(shooter);
			for (let q = 1; q < shooter.moves.length - 1; q++) {
				const incoming = structuredClone(shooter);
				const outgoing = structuredClone(shooter);
				delete incoming.moves[q]!.v0;
				delete outgoing.moves[q - 1]!.v1;
				variants.push(incoming, outgoing);
				delete unmarked.moves[q]!.v0;
				delete unmarked.moves[q - 1]!.v1;
			}
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			variants.push(unmarked);
			if (!extra && waypoint === 1600 && pickup === 1400) {
				// An explicit stop on either side still owns the plant.
				for (const arrivalStop of [true, false]) {
					const stopped = structuredClone(unmarked);
					if (arrivalStop) {
						stopped.moves[0]!.v1 = 0;
					} else {
						stopped.moves[1]!.v0 = 0;
					}
					throughJumpers(new Map([[1, stopped]]), ball);
					assert.strictEqual(stopped.moves[0]!.t1, waypoint);
					assert.strictEqual(stopped.moves[0]!.v1 ?? 0, 0);
				}
			}
			for (const variant of variants) {
				assert.strictEqual(throughJumpers(new Map([[1, variant]]), ball), 1);
				assert.deepEqual(variant.moves, shooter.moves);
			}
			const drive = shooter.moves[0]!;
			if (launch > 0) {
				const direct = track(
					[
						{ ...run(launch, arrival, 38, 22), anim: "dribble" },
						stand(arrival, 4000, 22),
					],
					structuredClone(shooter.acts),
				);
				assert.strictEqual(throughJumpers(new Map([[1, direct]]), ball), 1);
				assert.deepEqual(direct.moves, shooter.moves);
				assert.isBelow(drive.t0, launch);
				const needed = runMs(drive.from.x - drive.to.x, 18, 0, 1, drive.v1);
				assert.isAtMost(drive.t1 - drive.t0, needed + 1e-6);
				assert.isAtLeast(drive.t0, ball[0]!.t0);
				assert.isAtMost(runShape(drive.from.x - drive.to.x,
					(drive.t1 - drive.t0) / 1000, drive.v0, drive.v1).vc, 18);
			}
			const brake = shooter.moves.find((m) => m.t0 === 1500)!;
			const plant = shooter.moves.find((m) => m.t0 === 1700)!;
			assert.isTrue(plant !== undefined);
			const shape = runShape(
				drive.from.x - drive.to.x,
				(drive.t1 - drive.t0) / 1000,
				drive.v0,
				drive.v1,
			);
			assert.closeTo(paceAlong(shape, (drive.t1 - drive.t0) / 1000), 5.7, 1e-6);
			assert.strictEqual(brake.t0, 1500);
			assert.strictEqual(brake.v0, drive.v1);
			assert.strictEqual(drive.t1, Math.min(pickup, 1500));
			const coast = pickup < 1500 ? shooter.moves[1]! : drive;
			if (pickup < 1500) {
				assert.deepEqual(drive.to, coast.from);
				assert.strictEqual(coast.t0, pickup);
				assert.strictEqual(coast.t1, 1500);
				assert.strictEqual(coast.v0, drive.v1);
				assert.strictEqual(coast.v1, brake.v0);
				checkRamp(shooter, coast);
			}
			assert.deepEqual(coast.to, brake.from);
			assert.deepEqual(brake.to, plant.from);
			assert.strictEqual(brake.t1, 1700);
			assert.strictEqual(brake.v1, 4.8);
			assert.strictEqual(plant.v0, brake.v1);
			assert.strictEqual(plant.t0, 1700);
			assert.strictEqual(ball[1]!.t0, pickup);
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			assert.strictEqual(air.from.x, 22);
			assert.strictEqual(plant.t1, air.t0);
			assert.strictEqual(plant.v1, air.v0);
		}
	});

	test("catch-and-shoot drift preserves a moving pass target", () => {
		// Bracket the tracked ~4 ft/s catch and cover a hard cut as well.
		for (const [tc, distance] of [[1200, 6], [1400, 7], [1200, 16], [1400, 16]] as const) {
			const shooter = track(
				[run(0, 1750, 22 + distance, 22), stand(1750, 4000, 22)],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const ball: BallSeg[] = [
				{ kind: "fly", t0: 800, t1: tc, from: { pid: 2 }, to: { pid: 1 } },
				{ kind: "hold", t0: tc, pid: 1, style: "hold" },
				{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
			];
			const caught = spotAt(shooter, tc);
			const pace = paceAlong(runShape(distance, 1.75), tc / 1000);
			assert.strictEqual(throughJumpers(new Map([[1, shooter]]), ball), 1);
			assert.deepEqual(spotAt(shooter, tc), caught);
			const approach = shooter.moves[0]!;
			const gather = shooter.moves[1]!;
			assert.strictEqual(approach.t1, tc);
			assert.strictEqual(gather.t0, tc);
			for (const m of [approach, gather]) {
				const duration = (m.t1 - m.t0) / 1000;
				const shape = runShape(m.from.x - m.to.x, duration, m.v0, m.v1);
				assert.closeTo(paceAlong(shape, m === approach ? duration : 0), pace, 1e-6);
			}
			assert.deepEqual(spotAt(shooter, 1830), { x: 22, y: 20 });
		}
	});

	for (const pickup of [1600, 1750]) {
		test(`a running reception stays fixed through pickup at ${pickup} ms`, () => {
			for (const [tc, delay] of [[800, 0], [1000, 0], [800, 200], [1000, 120]] as const) {
				const drive: Move = { ...run(0, pickup, 38, 22), anim: "dribble" };
				const shooter = track(
					[drive, stand(pickup, 4000, 22)],
					[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
				);
				const ball: BallSeg[] = [
					{ kind: "fly", t0: 300, t1: tc, from: { pid: 2 }, to: { pid: 1 } },
					{ kind: "hold", t0: tc + delay, pid: 1, style: "dribble" },
					{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
					{ kind: "fly", t0: 2100, t1: 2950, from: { pid: 1 }, to: { x: 5.25, y: 25, z: 10 } },
				];
				if (delay > 0) {
					ball.splice(1, 0, { kind: "hold", t0: tc, pid: 1, style: "hold" });
				}
				const caught = spotAt(shooter, tc);
				const pace = paceAlong(runShape(16, pickup / 1000), tc / 1000);
				const tracks = new Map([[1, shooter]]);
				throughPullUps(tracks, ball);
				assert.deepEqual(spotAt(shooter, tc), caught);
				assert.strictEqual(throughJumpers(tracks, ball), 1);
				assert.deepEqual(spotAt(shooter, tc), caught);
				assert.strictEqual(shooter.moves[0]!.v1, pace);
				assert.strictEqual(shooter.moves[1]!.v0, pace);
				assert.strictEqual(shooter.moves.find((m) => m.t0 === 1700)?.v0, 4.8);
			}
		});
	}

	test("brakes on a live dribble when pickup leaves no separate gather", () => {
		for (const [pickup, arrival = pickup] of [
			[1634], [1650], [1699], [1700], [1750],
			// The last bounce can return exactly at takeoff.
			[1829], [1830], [1830, 1750],
			// The run can end before the final bounce returns.
			[1700, 1699], [1750, 1650],
			[1700, 1500], [1700, 1499], [1750, 1490],
		] as const) {
			const shooter = track(
				[
					{ ...run(0, arrival, 38, 22), anim: "dribble" },
					stand(arrival, 4000, 22),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const tracks = new Map([[1, shooter]]);
			assert.strictEqual(throughPullUps(tracks, ball), 0);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const [drive, brake, plant] = shooter.moves;
			const shape = runShape(
				drive!.from.x - drive!.to.x,
				drive!.t1 / 1000,
				drive!.v0,
				drive!.v1,
			);
			assert.closeTo(paceAlong(shape, 1.5), 5.7, 1e-6);
			assert.strictEqual(brake!.t0, 1500);
			assert.strictEqual(brake!.v0, drive!.v1);
			assert.strictEqual(brake!.t1, 1700);
			assert.strictEqual(brake!.v1, 4.8);
			assert.strictEqual(plant!.v0, brake!.v1);
			assert.strictEqual(plant!.t0, 1700);
			assert.strictEqual(ball[1]!.t0, pickup);
			const air = shooter.moves.find((m) => m.t0 === 1830)!;
			assert.strictEqual(air.from.x, 22);
			assert.strictEqual(plant!.t1, air.t0);
			assert.strictEqual(plant!.v1, air.v0);

			// A player already set before the approach window keeps his stop.
			const set = track(
				[
					{ ...run(0, 1300, 38, 22), anim: "dribble" },
					stand(1300, 4000, 22),
				],
				shooter.acts,
			);
			const original = structuredClone(set.moves[0]);
			throughJumpers(new Map([[1, set]]), ball);
			assert.deepEqual(set.moves[0], original);
			assert.deepEqual(spotAt(set, 1500), { x: 22, y: 20 });

			// A drive starting after the first sample cannot be retimed
			// back through the preceding play.
			const short = track(
				[
					{ ...run(1520, pickup, 23, 22), anim: "dribble" },
					stand(pickup, 4000, 22),
				],
				shooter.acts,
			);
			throughJumpers(new Map([[1, short]]), ball);
			assert.strictEqual(short.moves[0]!.t0, 1520);
			assert.isTrue(short.moves.every((m) => m.t1 > m.t0));
		}
	});

	test("an early pickup keeps a feasible approach within the run limit", () => {
		for (const sign of [-1, 1]) {
			const start = 200;
			const pickup = 1350;
			const distance = 16;
			const x = 22;
			const shooter = track(
				[
					{ ...run(start, pickup, x + sign * distance, x), anim: "dribble" },
					stand(pickup, 4000, x),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const tracks = new Map([[1, shooter]]);
			assert.strictEqual(throughPullUps(tracks, ball), 1);
			assert.strictEqual(throughJumpers(tracks, ball), 1);
			const drive = shooter.moves[0]!;
			assert.strictEqual(drive.t1, pickup);
			const shape = runShape(
				Math.abs(drive.from.x - drive.to.x),
				(pickup - start) / 1000,
				drive.v0,
				drive.v1,
			);
			assert.isAtMost(shape.vc, 18);
			assert.closeTo(shape.v1, shooter.moves[1]!.v0!, 1e-6);
			assert.strictEqual(shooter.moves.find(m => m.t0 === 1830)!.from.x, x);
		}
	});

	test("a pull-up brakes through pickup into airborne drift without a stall", () => {
		for (const [sign, distance, start, pickup, arrival = pickup] of [
			[-1, 16, 0, 1500],
			[1, 16, 0, 1500],
			[1, 3.3, 800, 1500],
			[1, 16, 0, 1100],
			[1, 16, 0, 1490],
			[-1, 16, 0, 1490],
			[1, 3.3, 800, 1480],
			[1, 16, 0, 1550],
			[1, 16, 0, 1570],
			[1, 16, 0, 1633],
			[-1, 16, 0, 1550],
			[1, 8.18, 365, 1064, 1538],
		] as const) {
			const x = 22;
			const shooter = track(
				[
					{ ...run(start, arrival, x + sign * distance, x), anim: "dribble" },
					stand(arrival, 4000, x),
				],
				[act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] })],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: pickup, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			const repeated = structuredClone(shooter);
			const repeatedTracks = new Map([[1, repeated]]);
			const segments: BallSeg[] = [
				ball[0]!,
				ball[1]!,
				{ kind: "hold", t0: 1600, pid: 1, style: "hold" },
				ball[2]!,
			];
			const interrupted = structuredClone(segments);
			interrupted[1] = { kind: "hold", t0: pickup, pid: 2, style: "hold" };
			assert.strictEqual(throughPullUps(repeatedTracks, interrupted), 0);
			assert.deepEqual(repeated.moves, shooter.moves);

			const tracks = new Map([[1, shooter]]);
			assert.strictEqual(
				throughPullUps(tracks, ball),
				arrival === pickup ? 1 : 0,
			);
			if (pickup >= 1550) {
				// Even an already active dip reserves the final 60 ms for set.
				assert.isAtMost(shooter.moves[1]!.t1, 1830 - 60);
			}
			// Redundant hold markers must preserve the original pickup and pace.
			throughPullUps(repeatedTracks, segments);
			assert.deepEqual(repeated.moves, shooter.moves);
			// A required run before landing rules out the drift. Planning
			// the gather must leave the original approach intact in that case.
			const blocked = structuredClone(shooter);
			blocked.moves.at(-1)!.t1 = 2300;
			blocked.moves.push(run(2300, 4000, x, x + 6));
			const before = structuredClone(blocked.moves);
			assert.strictEqual(throughJumpers(new Map([[1, blocked]]), ball), 0);
			assert.deepEqual(blocked.moves, before);

			assert.strictEqual(throughJumpers(tracks, ball), 1);
			throughJumpers(repeatedTracks, segments);
			assert.deepEqual(repeated.moves, shooter.moves);
			const drive = shooter.moves.find((m) => m.t1 === pickup);
			if (pickup > 1500) {
				const approach = shooter.moves[0]!;
				const duration = (approach.t1 - approach.t0) / 1000;
				const shape = runShape(
					Math.abs(approach.to.x - approach.from.x),
					duration,
					approach.v0,
					approach.v1,
				);
				assert.closeTo(paceAlong(shape, 1.5), 5.7, 1e-6);
				assert.strictEqual(approach.t1, 1500);
				assert.strictEqual(drive!.anim, "dribble");
			}
			const airIndex = shooter.moves.findIndex((m) => m.t0 === 1830);
			const plant = shooter.moves[airIndex - 1];
			const air = shooter.moves[airIndex];
			const at = Math.max(pickup, 1500);
			const sample = shooter.moves.find((m) => m.t0 <= at && m.t1 > at)!;
			assert.isTrue(sample.steady);
			const shape = evenShape(
				Math.abs(sample.to.x - sample.from.x),
				(sample.t1 - sample.t0) / 1000,
				sample.v0,
				sample.v1,
			);
			const pace = paceAlong(shape, (at - sample.t0) / 1000);
			assert.closeTo(pace, drive!.v1!, 1e-6);
			assert.strictEqual(plant!.t0, 1700);
			if (distance === 16) {
				// Interpolate between the measured -600 and -400 ms speeds.
				const expected = 5.7 - ((at - 1500) / 200) * (5.7 - 4.8);
				assert.closeTo(drive!.v1!, expected, 1e-6);
				assert.closeTo(plant!.v0!, 4.8, 1e-6);
			} else {
				assert.closeTo(Math.abs(drive!.to.x - x), distance * 0.4, 1e-6);
				assert.strictEqual(drive!.t1, pickup);
				assert.isBelow(plant!.v0!, 4.8);
				assert.isAbove(plant!.v0!, air!.v0!);
			}
			assert.strictEqual(air!.t0, 1830);
			assert.deepEqual(air!.from, { x, y: 20 });
			for (let i = 1; i <= airIndex; i++) {
				const a = shooter.moves[i - 1]!;
				const b = shooter.moves[i]!;
				assert.deepEqual(a.to, b.from);
				assert.strictEqual(a.t1, b.t0);
				assert.strictEqual(a.v1, b.v0);
			}
			for (const m of shooter.moves.slice(1, airIndex)) {
				const travel = (m.from.x - m.to.x) * sign;
				const expected = ((m.v0! + m.v1!) * (m.t1 - m.t0)) / 2000;
				assert.closeTo(travel, expected, 1e-6);
				const mid = spotAt(shooter, (m.t0 + m.t1) / 2);
				assert.closeTo(
					(m.from.x - mid.x) * sign,
					((3 * m.v0! + m.v1!) * (m.t1 - m.t0)) / 8000,
					1e-6,
				);
				assert.isAtLeast(m.v0!, m.v1!);
			}
		}
	});

	test("a recent step-back or side-step carries its direction into the shot", () => {
		for (const [dx, dy] of [[2.6, 0], [0, -2.6]] as const) {
			const shooter = track(
				[
					{
						...run(900, 1460, 22 - dx, 22),
						from: { x: 22 - dx, y: 20 - dy },
						anim: dx ? "back" : "shuffle",
					},
					stand(1460, 4000, 22),
				],
				[
					act(860, 1460, "stepBack", { jump: [0.25, 0.85, 0.4] }),
					act(1550, 2550, "shoot", { jump: [0.28, 0.87, 1.4] }),
				],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: 860, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2100,
					t1: 2950,
					from: { pid: 1 },
					to: { x: 5.25, y: 25, z: 10 },
				},
			];
			// A drive into the hop needs its plant even when pickup occurs
			// before the hop starts. Keep the authored hop entry intact.
			for (const pickup of [700, 860, 900]) {
				const foot = shooter.moves[0]!.from;
				const creator = track(
					[
						{
							...run(0, 820, 32, foot.x),
							anim: "dribble",
							from: { x: 32, y: foot.y },
							to: { ...foot },
						},
						{ ...stand(820, 900, foot.x), from: foot, to: foot },
						...structuredClone(shooter.moves),
					],
					shooter.acts,
				);
				const tracks = new Map([[1, creator]]);
				const sequence = structuredClone(ball);
				sequence[1]!.t0 = pickup;
				throughPullUps(tracks, sequence);
				const index = creator.moves.findIndex((m) => m.t0 === 900);
				assert.deepEqual(creator.moves[index], shooter.moves[0]);
				const plant = creator.moves[index - 1]!;
				assert.strictEqual(plant.v1 ?? 0, 0);
				assert.deepEqual(plant.to, foot);
				if (pickup === 700) {
					checkRamp(creator, plant);
				}
				assert.strictEqual(throughJumpers(tracks, sequence), 1);
				assert.deepEqual(creator.moves[index], shooter.moves[0]);
			}

			// The pickup pass runs before jumper drift. A pickup during or
			// just after the hop must leave its landing and separation intact.
			for (const pickup of [1300, 1460, 1500]) {
				const creator = structuredClone(shooter);
				const tracks = new Map([[1, creator]]);
				const sequence = structuredClone(ball);
				sequence[1]!.t0 = pickup;
				assert.strictEqual(throughPullUps(tracks, sequence), 0);
				assert.deepEqual(creator.moves, shooter.moves);
				assert.strictEqual(throughJumpers(tracks, sequence), 1);
				assert.deepEqual(creator.moves[0], shooter.moves[0]);
				assert.deepEqual(spotAt(creator, 1460), { x: 22, y: 20 });
				const at = spotAt(creator, 2100);
				assert.isAbove((at.x - 22) * dx + (at.y - 20) * dy, 0);
				assert.closeTo((at.x - 22) * dy - (at.y - 20) * dx, 0, 1e-6);
			}

			// A later hop leaves less than the usual dip. Preserve the
			// landing beat and use only the remaining time to build speed.
			for (const end of [1560, 1630, 1740, 1820]) {
				const late = structuredClone(shooter);
				late.acts[0]!.t1 = end;
				late.moves[0]!.t1 = end;
				late.moves[1]!.t0 = end;
				const before = structuredClone(late.moves);
				const count = throughJumpers(new Map([[1, late]]), ball);
				if (end === 1820) {
					assert.strictEqual(count, 0);
					assert.deepEqual(late.moves, before);
					continue;
				}
				assert.strictEqual(count, 1);
				assert.deepEqual(late.moves[0], before[0]);
				const dip = late.moves.find((m) => m.t1 === 1830)!;
				assert.strictEqual(dip.t0, Math.max(end, 1580));
				assert.strictEqual(dip.v1, late.moves.find((m) => m.t0 === 1830)!.v0);
				const at = spotAt(late, 2100);
				assert.isAbove((at.x - 22) * dx + (at.y - 20) * dy, 0);
				assert.closeTo((at.x - 22) * dy - (at.y - 20) * dx, 0, 1e-6);
			}

			// An ordinary stop after the same movement still steps toward the rim.
			const ordinary = structuredClone(shooter);
			ordinary.acts.shift();
			assert.strictEqual(throughJumpers(new Map([[1, ordinary]]), ball), 1);
			assert.isBelow(spotAt(ordinary, 2100).x, 22);

			assert.strictEqual(throughJumpers(new Map([[1, shooter]]), ball), 1);
			const release = spotAt(shooter, 2100);
			assert.isAbove((release.x - 22) * dx + (release.y - 20) * dy, 0);
			assert.closeTo((release.x - 22) * dy - (release.y - 20) * dx, 0, 1e-6);
		}
	});

	test("a catch during the shooting dip leaves time to plant before lift", () => {
		for (const tc of [1800, 1840, 2000]) {
			const tr = track(
				[run(0, 1750, 40, 60), stand(1750, 4000, 60)],
				[act(1800, 2800, "shoot", { jump: [0.28, 0.87, 1.5] })],
			);
			const before = structuredClone(tr.moves);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 2, style: "hold" },
				{ kind: "fly", t0: 1400, t1: tc, from: { pid: 2 }, to: { pid: 1 } },
				{ kind: "hold", t0: tc, pid: 1, style: "hold" },
			];
			const count = throughPasses(new Map([[1, tr]]), ball);
			if (tc === 2000) {
				assert.strictEqual(count, 0);
				assert.deepEqual(tr.moves, before);
				continue;
			}
			assert.strictEqual(count, 1);
			const gather = tr.moves[1]!;
			assert.strictEqual(gather.t0, tc);
			assert.isAtMost(gather.t1, 2080 - 60);
			checkRamp(tr, gather);
		}
	});

	test("only a grounded, nonblocking recovery permits the next gather", () => {
		for (const [quiet, flash, landing, allowed] of [
			[true, false, 1700, true],
			[false, true, 1700, true],
			[false, false, 1700, false],
			[true, false, 1900, false],
		] as const) {
			const recovery = act(1000, 2000, "shoot", {
				quiet, flash, jump: [0.2, (landing - 1000) / 1000, 1.5],
			});
			const shot = act(1800, 2800, "shoot", { jump: [0.28, 0.87, 1.5] });
			const shooter = track(
				[run(0, 1750, 40, 60), stand(1750, 4000, 60)],
				landing > 1840 ? [shot, recovery] : [recovery, shot],
			);
			const ball: BallSeg[] = [
				{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
				{ kind: "hold", t0: 1840, pid: 1, style: "hold" },
				{ kind: "fly", t0: 2200, t1: 3100, from: { pid: 1 }, to: { x: 88, y: 25, z: 10 } },
			];
			const before = structuredClone(shooter.moves);
			assert.strictEqual(throughPullUps(new Map([[1, shooter]]), ball), allowed ? 1 : 0);
			if (allowed) {
				const gather = shooter.moves[1]!;
				checkRamp(shooter, gather);
				assert.strictEqual(gather.t0, 1840);
				assert.isAtMost(gather.t1, 2080 - 60);
			} else {
				assert.deepEqual(shooter.moves, before);
			}
		}
	});

	test("a jumper off the catch is no pull-up", () => {
		const shooter = track(
			[run(0, 1500, 40, 60), stand(1500, 4000, 60)],
			[act(1900, 2900, "shoot", { jump: [0.28, 0.87, 1.5] })],
		);
		const ball: BallSeg[] = [
			{ kind: "fly", t0: 1200, t1: 1700, from: { pid: 2 }, to: { pid: 1 } },
			{ kind: "hold", t0: 1700, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: 2100,
				t1: 3100,
				from: { pid: 1 },
				to: { x: 88, y: 25, z: 10 },
			},
		];
		assert.strictEqual(throughPullUps(new Map([[1, shooter]]), ball), 0);
		assert.strictEqual(shooter.moves[0]!.t1, 1500);
	});

	test("hopping on into the air the way he was going, the hop's first step is one run with the one in", () => {
		const tr = track(
			[
				run(0, 1500, 40, 60),
				{ ...run(1500, 1700, 60, 61), v1: 4 },
				{ ...run(1700, 2000, 61, 62.2), v0: 4, v1: 4 },
				{ ...stand(2000, 4000, 62.2) },
			],
			[act(1650, 2650, "shoot", { jump: [0.28, 0.87, 1.5] })],
		);
		assert.isTrue(carryThrough(tr, 1400));
		assert.strictEqual(tr.moves.length, 3);
		const [a, b] = tr.moves;
		assert.strictEqual(a!.t1, b!.t0);
		assert.deepEqual(a!.to, b!.from);
		assert.strictEqual(a!.v1, b!.v0);
	});

	test("the stride or two after a run of the set's spacing is his own, as the run was", () => {
		const m = run(0, 1500, 40, 60);
		const tr = track([m, stand(1500, 4000, 60)], [act(1700, 1900, "catch")]);
		const spacing = new Set<Move>([m]);
		assert.isTrue(carryThrough(tr, 1800, spacing));
		assert.strictEqual(tr.moves[0], m);
		assert.isTrue(spacing.has(tr.moves[1]!));
	});

	test("a pass he catches and holds on to, nothing after it: eased to a stop over most of a second, not pulled up in a stride", () => {
		const moves = () => [run(0, 1500, 40, 60), stand(1500, 5000, 60)];
		const held = track(moves(), [act(1700, 1900, "catch")]);
		assert.isTrue(carryThrough(held, 1800, undefined, true));
		const [a, b] = held.moves;
		checkRamp(held, b!);
		const T = (b!.t1 - b!.t0) / 1000;
		assert.isAtLeast(T, 0.6);
		// (Easing off - not braking as a stride or two to stop takes, 11 ft/s
		// a second.)
		assert.isAtMost(a!.v1! / T, 6);
		assert.deepEqual(b!.to, { x: 60, y: 20 });
		// (A loose ball, say: gathered in a stride or two, as before.)
		const loose = track(moves(), [act(1700, 1900, "catch")]);
		assert.isTrue(carryThrough(loose, 1800));
		assert.isAtMost(loose.moves[1]!.t1 - loose.moves[1]!.t0, 450);
	});

	test("stood a long while for it, or barely moved to it: as it was", () => {
		const long = track(
			[run(0, 500, 40, 60), stand(500, 4000, 60)],
			[act(1700, 1900, "catch")],
		);
		assert.isFalse(carryThrough(long, 1800));
		const short = track(
			[run(1000, 1500, 59, 60), stand(1500, 4000, 60)],
			[act(1700, 1900, "catch")],
		);
		assert.isFalse(carryThrough(short, 1800));
	});

	test("a run into a catch uses only grounded time inside the play", () => {
		for (const [tc, start, acts] of [
			[400, 0, []],
			[1800, 600, []],
			[600, 0, []],
			[1800, 1200, [act(500, 1200, "boxOut")]],
			[1800, 1200, [act(600, 1600, "contest", { quiet: true, jump: [0.1, 0.6, 1.4] })]],
		] as const) {
			const tr = track(
				[stand(0, tc + 100, 20), { ...run(tc + 100, tc + 3600, 20, 70), anim: "dribble" }],
				[...acts, act(tc - 100, tc + 100, "catch")],
			);
			assert.isTrue(carryThrough(tr, tc, undefined, true));
			assert.closeTo(spotAt(tr, start).x, 20, 1e-6);
			const into = tr.moves.find((m) => m.t1 === tc)!;
			assert.strictEqual(into.t0, start);
			checkRamp(tr, into);
			assert.isAtMost(into.v1! / ((tc - start) / 1000), 20 / 1.8 + 1e-9);
			const next = tr.moves[tr.moves.indexOf(into) + 1]!;
			assert.strictEqual(next.v0, into.v1);
			assert.deepEqual(next.from, into.to);
			assert.strictEqual(into.v0, 0);
			assert.isAbove(into.v1!, 0);
			assert.strictEqual(tr.moves.at(-1)!.t1, tc + 3600);
			assert.deepEqual(tr.moves.at(-1)!.to, { x: 70, y: 20 });
		}
	});

	test("stood for a pass he goes a long way with straight after: off on that run as it comes, caught going, there on time", () => {
		const tr = track(
			[stand(0, 1900, 20), run(1900, 5400, 20, 70)],
			[act(1700, 1900, "catch")],
		);
		assert.isTrue(carryThrough(tr, 1800, undefined, true));
		const into = tr.moves.find((m) => m.t1 === 1800)!;
		assert.isBelow(into.t0, 1800 - 400 + 1e-9);
		assert.strictEqual(into.v0, 0);
		assert.isAtLeast(into.v1!, 1.5);
		assert.isAtMost(into.v1!, 5);
		// (A few steps along the run already - the way it goes.)
		assert.isAbove(into.to.x, 20);
		assert.isBelow(into.to.x, 25);
		// (Stood till he sets off, no longer.)
		assert.strictEqual(tr.moves[0]!.t1, into.t0);
		// (One unbroken way on from there, at his pace through the catch, to
		// the end of the run at its time.)
		const k = tr.moves.indexOf(into);
		for (let i = k; i < tr.moves.length - 1; i++) {
			const [a, b] = [tr.moves[i]!, tr.moves[i + 1]!];
			assert.strictEqual(a.t1, b.t0);
			assert.deepEqual(a.to, b.from);
			assert.strictEqual(a.v1, b.v0);
		}
		assert.deepEqual(tr.moves.at(-1)!.to, { x: 70, y: 20 });
		assert.strictEqual(tr.moves.at(-1)!.t1, 5400);
	});

	test("off a long way with it straight off the catch: gets up to his pace over most of a second and more, not flat out", () => {
		const tr = track(
			[run(0, 1500, 40, 30), stand(1500, 1900, 30), run(1900, 6400, 30, 80)],
			[act(1700, 1900, "catch")],
		);
		assert.isTrue(carryThrough(tr, 1800, undefined, true));
		const up = tr.moves.find((m) => m.steady)!;
		assert.isAtLeast(up.t0, 1800);
		assert.isAtMost(up.t0, 1900);
		const T = (up.t1 - up.t0) / 1000;
		assert.isAtLeast(T, 0.6);
		assert.isAbove(up.v1!, up.v0!);
		// (Built up steadily, at no more than a man flat out: 20 ft/s.)
		assert.isAtMost(up.v1!, 20);
		assert.isAtMost((up.v1! - up.v0!) / T, 20 / 1.8 + 1e-9);
		const L = (m: Move) => Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);
		assert.closeTo(
			(L(up) / T) * 2,
			up.v0! + up.v1!,
			1e-6,
			"covered at the average of the two paces",
		);
		// At half time he has covered less than half the distance.
		const mid = spotAt(tr, (up.t0 + up.t1) / 2);
		assert.closeTo(mid.x - up.from.x, ((3 * up.v0! + up.v1!) * T) / 8, 1e-6);
		// (The rest of the run on from there at that pace, there on time.)
		const rest = tr.moves[tr.moves.indexOf(up) + 1]!;
		assert.strictEqual(rest.v0, up.v1);
		assert.deepEqual(rest.from, up.to);
		assert.deepEqual(rest.to, { x: 80, y: 20 });
		assert.strictEqual(rest.t1, 6400);
	});

	test("only a few steps on after it, or no time to get going gently: as before", () => {
		const short = track(
			[stand(0, 1900, 20), run(1900, 3400, 20, 30)],
			[act(1700, 1900, "catch")],
		);
		carryThrough(short, 1800, undefined, true);
		assert.isFalse(
			short.moves.some((m) => m.t1 === 1800 && m.v1 !== undefined),
		);
		const rushed = track(
			[run(0, 1500, 40, 30), stand(1500, 1900, 30), run(1900, 3700, 30, 80)],
			[act(1700, 1900, "catch")],
		);
		assert.isTrue(carryThrough(rushed, 1800, undefined, true));
		assert.isFalse(rushed.moves.some((m) => m.steady));
	});
});

describe("closing out through the shot", () => {
	const shooterAt = (x: number, y: number): Track => ({
		...track([
			{
				t0: 0,
				t1: 4000,
				from: { x, y },
				to: { x, y },
				anim: "stand" as Move["anim"],
			},
		]),
		pid: 1,
		team: 0,
	});
	const defender = (moves: Move[], acts: Act[]): Track => ({
		...track(moves, acts),
		pid: 2,
		team: 1,
	});
	const contest = act(1740, 2420, "contest", { jump: [0.095, 0.955, 1.46] });
	const off = 1740 + 0.095 * 680;
	const down = 1740 + 0.955 * 680;
	const shot: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 2000,
			t1: 3000,
			from: { pid: 1 },
			to: { x: 88.75, y: 25, z: 10 },
		},
	];
	const closeout = (): Move => ({
		t0: 0,
		t1: 1500,
		from: { x: 60, y: 35 },
		to: { x: 60, y: 25 },
		anim: "closeout",
	});
	const checkMovingContest = (
		shooter: Track, man: Track, until = 1700,
		play: BallSeg[] = [{ kind: "hold", t0: 0, pid: 1, style: "dribble" }, shot[1]!],
	) => {
		const gap = () => {
			let min = Infinity;
			for (let t = 200; t <= until; t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(man, t);
				min = Math.min(min, Math.hypot(a.x - b.x, a.y - b.y));
			}
			return min;
		};
		assert.isAbove(gap(), 1.5);
		assert.strictEqual(throughContests(new Map([[1, shooter], [man.pid, man]]), play), 1);
		assert.isAtLeast(gap(), 1.5);
	};

	test("an early airborne contest clears the final dribble before lift", () => {
		const shooter = shooterAt(43, 26.8);
		shooter.moves = [{
			...run(200, 1800, 43, 62.2), anim: "dribble",
			from: { x: 43, y: 26.8 }, to: { x: 62.2, y: 26.8 },
			steady: true, v0: 12, v1: 12,
		}];
		shooter.acts.push(act(1600, 2600, "shoot", { jump: [0.2, 0.8, 1.4] }));
		const man = defender([closeout()], [
			act(1400, 2400, "contest", { jump: [0.1, 0.9, 1.46] }),
		]);
		checkMovingContest(shooter, man, 2300);
	});

	test("a delayed closeout must vacate the lane before the drive crosses", () => {
		const shooter = shooterAt(52, 30);
		shooter.moves = [{
			...run(200, 1700, 52, 70), anim: "dribble",
			from: { x: 52, y: 30 }, to: { x: 70, y: 30 },
			steady: true, v0: 12, v1: 12,
		}];
		shooter.acts.push(act(1500, 2500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		const man = defender([
			{ ...closeout(), from: { x: 60, y: 30 }, t1: 1000 },
		], [contest]);
		man.pid = 7;
		checkMovingContest(shooter, man);
	});
	test("a closeout respects the drive before lift", () => {
		const shooter = shooterAt(48, 28.5);
		shooter.moves = [{
			...run(200, 1700, 48, 66), anim: "dribble",
			from: { x: 48, y: 28.5 }, to: { x: 66, y: 28.5 },
			steady: true, v0: 12, v1: 12,
		}];
		shooter.acts.push(act(1500, 2500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		const man = defender([closeout()], [contest]);
		checkMovingContest(shooter, man);
	});
	test("a closeout clears a moving receiver before a quick jumper", () => {
		const shooter = shooterAt(48, 28.5);
		shooter.moves = [{
			...run(200, 1700, 48, 66),
			from: { x: 48, y: 28.5 }, to: { x: 66, y: 28.5 },
			steady: true, v0: 12, v1: 12,
		}];
		shooter.acts.push(act(1500, 2500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		const quick: BallSeg[] = [
			{ kind: "fly", t0: 900, t1: 1300, from: { pid: 3 }, to: { pid: 1 } },
			{ kind: "hold", t0: 1300, pid: 1, style: "hold" },
			shot[1]!,
		];
		for (const pid of [2, 11]) {
			const man = defender([closeout()], [contest]);
			man.pid = pid;
			checkMovingContest(shooter, man, 1700, quick);
			// A clip can start at the catch with no incoming flight.
			const clipped = defender([closeout()], [contest]);
			clipped.pid = pid;
			checkMovingContest(shooter, clipped, 1700, quick.slice(1));
			assert.deepEqual(clipped.moves, man.moves);
		}
	});
	const nearestTo = (
		tr: Track,
		P: { x: number; y: number },
		t0: number,
		t1: number,
	) => {
		let d = Infinity;
		for (let t = t0; t <= t1; t += 10) {
			const Q = spotAt(tr, t);
			d = Math.min(d, Math.hypot(Q.x - P.x, Q.y - P.y));
		}
		return d;
	};

	const riseGap = (x: number, y: number, angle: number, continuous = false) => {
		// Upper-decile off-dribble drift across the closeout before release.
		const speed = 4.5;
		const at = (t: number) => ({
			x: x + (speed * Math.cos(angle) * (t - 2000)) / 1000,
			y: y + (speed * Math.sin(angle) * (t - 2000)) / 1000,
		});
		const shooter = shooterAt(x, y);
		shooter.acts.push(act(1500, 2500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		shooter.moves = [
			{
				...run(1700, 2300, 60, 60),
				from: at(1700),
				to: at(2300),
				v0: speed,
				v1: speed,
			},
		];
		const d = defender([closeout()], [contest]);
		const tracks = new Map([
			[1, shooter],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		if (continuous) {
			assert.strictEqual(d.moves[0]!.t1, off);
		}
		let gap = Infinity;
		for (let t = off; t <= 2000; t++) {
			const a = spotAt(shooter, t);
			const b = spotAt(d, t);
			gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y));
		}
		return gap;
	};

	test("keeps a drifting shooter clear of an early contest throughout the rise", () => {
		assert.isAtLeast(riseGap(61.6, 24.7, 0.7), 1.5 - 1e-6);
	});

	test("an intermediate closeout pace clears the rise when both extremes fail", () => {
		assert.isAtLeast(riseGap(61.2, 24.02, 1.2, true), 1.5 - 1e-6);
	});

	test("retains the moving contest when the rise cannot fully clear", () => {
		// With the defender frozen at the release spot the gap falls to 1.23 ft.
		assert.isAbove(riseGap(60.1, 23.45, -0.6), 1.42);
	});

	for (const overlap of [false, true]) {
		test(`keeps clearance during lateral drift (overlapping recovery=${overlap})`, () => {
			const shooter = shooterAt(58.8, 23);
			if (overlap) {
				// The prior landing precedes this jump, but its recovery spans release.
				shooter.acts.push(act(1100, 2100, "shoot", { jump: [0.1, 0.65, 1.4] }));
			}
			shooter.acts.push(act(1600, 2800, "shoot", { jump: [1 / 6, 5 / 6, 1.4] }));
			shooter.moves = [{
				...run(1800, 2600, 57.9, 61.5),
				from: { x: 57.9, y: 23 },
				to: { x: 61.5, y: 23 },
				v0: 4.5,
				v1: 4.5,
			}];
			const d = defender([closeout()], [{ ...contest, t0: 1940, t1: 2620 }]);
			const tracks = new Map([[1, shooter], [2, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			let gap = Infinity;
			for (let t = 2000; t <= 2589; t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(d, t);
				gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y));
			}
			assert.isAtLeast(gap, 1.5 - 1e-6);
		});
	}

	const checkLateralBrake = (
		running: boolean,
		late = false,
		path?: "crossing" | "away" | "vacated" | "landingCross",
	) => {
		const crossing = path === "crossing";
		const vacated = path === "vacated";
		const landingCross = path === "landingCross";
		for (const side of [-1, 1]) {
			// Upper-decile SportVU drift, then brake at 15 ft/s².
			const land = late ? 2600 : 2400;
			const exit = down + (late ? 200 : 100);
			const [y, offset] = ({
				landingCross: [22.3, -1.9],
				vacated: [21.9, -1],
				away: [24.4, 1.9],
				crossing: [22.1, -0.1],
				late: [22.7, -2],
				normal: [22.8, -1.6],
			} as const)[path ?? (late ? "late" : "normal")];
			const at = (t: number) => ({
				x: 60 + side * (offset + (4.5 * (t - 2000)) / 1000),
				y,
			});
			const shooter = shooterAt(at(2000).x, y);
			shooter.acts.push(act(1600, land + 200, "shoot", {
				jump: [200 / (land - 1400), 1 - 200 / (land - 1400), 1.4],
			}));
			shooter.moves = [
				{
					...run(1800, land, 60, 60),
					from: at(1800),
					to: at(land),
					v0: 4.5,
					v1: 4.5,
				},
				{
					...run(land, land + 300, 60, 60),
					from: at(land),
					to: at(land + 150),
					steady: true,
					v0: 4.5,
					v1: 0,
				},
			];
			const moves = [closeout()];
			if (running) {
				moves.push({
					...run(exit, 3800, 60, 60 + side * 15),
					from: { x: 60, y: 25 },
					to: { x: 60 + side * 15, y: 25 },
				});
			}
			const d = defender(moves, [contest]);
			if (vacated || landingCross) {
				d.pid = 3;
			}
			if (crossing) {
				d.pid = 5;
			}
			const tracks = new Map([[1, shooter], [d.pid, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			const release = spotAt(d, 2000);
			assert.closeTo(release.x, 60, 1e-12);
			assert.closeTo(release.y, 25, 1e-12);
			if (running) {
				assert.isAbove(d.moves.at(-1)!.v0!, 0);
			}
			if (vacated) {
				// The shooter has cleared this space before the defender stops.
				const stop = d.moves.at(-1)!;
				assert.isBelow(nearestTo(shooter, stop.to, land, stop.t1), 1.5);
			}
			let gap = Infinity;
			if (crossing || landingCross) {
				const flight = d.moves.find((m) => m.t0 === off)!;
				assert.isBelow((flight.to.x - 60) * side, 0);
			}
			for (let t = off; t <= (running ? exit : land + 300); t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(d, t);
				gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y));
			}
			assert.isAtLeast(gap, 1.5 - 1e-6);
		}
	};

	test("a closeout clears the rise as the shooter drifts away from the approach line", () => {
		checkLateralBrake(false, false, "away");
	});

	test("a defender bends behind a shooter crossing only after touchdown", () => {
		checkLateralBrake(false, false, "landingCross");
	});

	test("a defender can stop in space the shooter has already cleared", () => {
		checkLateralBrake(false, false, "vacated");
	});

	test("a closeout stops clear of lateral travel through the landing brake", () => {
		checkLateralBrake(false);
	});

	test("a closeout clears a drifting shooter while braking into a run", () => {
		checkLateralBrake(true);
	});

	test("a defender can brake to rest or into a run while the shooter is still airborne", () => {
		checkLateralBrake(true, true);
		checkLateralBrake(false, true);
	});

	test("a closeout bends behind a shooter crossing the approach line", () => {
		checkLateralBrake(true, true, "crossing");
	});

	const checkLanding = (exitSpeed: number, start = 1600) => {
		const shooter = shooterAt(60, 20.5);
		shooter.acts.push(act(start, start + 1000, "shoot", { jump: [0.2, 0.8, 1.4] }));
		// Upper decile off-dribble drift, then the usual landing brake.
		const speed = 4.5;
		// Interpolating the same touchdown from the two action endpoints
		// can differ by one floating-point step from start + 0.8 * duration.
		const land = 0.2 * start + 0.8 * (start + 1000);
		const stop = land + (1000 * (speed - exitSpeed)) / 15;
		const at = (t: number) => ({ x: 60, y: 20.5 + (speed * (t - 2000)) / 1000 });
		shooter.moves = [
			{
				...run(start + 200, land, 60, 60),
				from: at(start + 200),
				to: at(land),
				v0: speed,
				v1: speed,
			},
			{
				...run(land, stop, 60, 60),
				from: at(land),
				to: at(land + ((stop - land) * (speed + exitSpeed)) / (2 * speed)),
				v0: speed,
				v1: exitSpeed,
			},
		];
		if (exitSpeed > 0) {
			const from = shooter.moves[1]!.to;
			shooter.moves.push({
				...run(stop, 3500, 60, 65),
				from,
				to: { x: 65, y: from.y },
				v0: exitSpeed,
			});
		}
		const d = defender([closeout()], [contest]);
		const tracks = new Map([[1, shooter], [2, d]]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		assert.deepEqual(spotAt(d, 2000), { x: 60, y: 25 });
		let gap = Infinity;
		for (let t = 2000; t <= stop; t++) {
			const a = spotAt(shooter, t);
			const b = spotAt(d, t);
			gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y));
		}
		assert.isAtLeast(gap, 1.5 - 1e-6);
	};

	test("a closeout clears the drifting shooter through both landing steps", () => {
		checkLanding(0);
		checkLanding(0, 1599);
	});

	test("a closeout clears the landing brake into the next run", () => {
		checkLanding(1.5);
		checkLanding(1.5, 1599);
	});

	test("an explicit wait before the final shuffle preserves the same closeout as a gap", () => {
		const plan = (wait: boolean, pinned = false) => {
			const step = { x: 60, y: 26 };
			const d = defender([
				{ ...closeout(), t0: 500, t1: 1450, to: step },
				...(wait ? [{ ...stand(1450, 1550, 60), from: step, to: step }] : []),
				{ ...closeout(), t0: 1550, t1: 1750, from: step, anim: "shuffle" },
			], [contest]);
			if (pinned) {
				d.acts.unshift(act(1460, 1540, "contest"));
			}
			d.pid = 25;
			const tracks = new Map([[1, shooterAt(60, 20)], [d.pid, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			assert.closeTo(spotAt(d, 2000).y, 25, 1e-6);
			return d.moves;
		};
		assert.deepEqual(plan(true), plan(false));
		assert.strictEqual(plan(true, true)[0]!.t1, 1450);
	});

	test("a closeout ending just after release preserves the live gap at release", () => {
		for (const lead of [0, 10, 20]) {
			const t0 = 2000 - lead - 0.095 * 680;
			const d = defender(
				[{ ...closeout(), t0: 1200, t1: 2025, steady: true }],
				[{ ...contest, t0, t1: t0 + 680 }],
			);
			const tracks = new Map([[1, shooterAt(60, 20)], [2, d]]);
			const before = spotAt(d, 2000);
			assert.isAbove(before.y, 25);
			assert.strictEqual(throughContests(tracks, shot), 1);
			const after = spotAt(d, 2000);
			assert.closeTo(after.y, before.y, 1e-6);
			assert.closeTo(after.x, before.x, 1e-6);
		}
	});

	test("a closeout stood for the shot is still coming as it goes up: on the play's spot then, into the air at that pace, stopped short of him", () => {
		const d = defender([closeout(), stand(1500, 4000, 60)], [contest]);
		d.moves[1]!.from = { x: 60, y: 25 };
		d.moves[1]!.to = { x: 60, y: 25 };
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		const [a, air, brake] = d.moves;
		// (On the play's spot as it leaves his hands - the room it gives him.)
		const R = spotAt(d, 2000);
		assert.isBelow(Math.hypot(R.x - 60, R.y - 25), 1e-6);
		assert.strictEqual(a!.t1, off);
		assert.isAtLeast(a!.v1!, 1.5);
		assert.strictEqual(air!.t0, off);
		assert.strictEqual(air!.t1, down);
		assert.strictEqual(air!.v0, a!.v1);
		assert.strictEqual(air!.v1, a!.v1);
		assert.strictEqual(brake!.v1, 0);
		checkRamp(d, brake!);
		assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 4000), 1.5 - 1e-6);
	});

	test("off to the boards straight after he comes down, he goes on into it", () => {
		for (const [pid, x] of [[2, 75], [5, 63]] as const) {
			const d = defender(
				[
					closeout(),
					{
						...stand(1500, down + 200, 60),
						from: { x: 60, y: 25 },
						to: { x: 60, y: 25 },
					},
					{
						t0: down + 200,
						t1: 3500,
						from: { x: 60, y: 25 },
						to: { x, y: 25 },
						anim: "run",
					},
				],
				[contest],
			);
			d.pid = pid;
			const tracks = new Map([
				[1, shooterAt(60, 20)],
				[pid, d],
			]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			const n = d.moves.at(-1)!;
			const brake = d.moves.at(-2)!;
			assert.strictEqual(brake.t1, n.t0);
			assert.deepEqual(brake.to, n.from);
			assert.isAbove(n.v0!, 0);
			assert.strictEqual(brake.v1, n.v0);
			const dx = n.to.x - n.from.x;
			const dy = n.to.y - n.from.y;
			const L = Math.hypot(dx, dy);
			const bx = brake.to.x - brake.from.x;
			const by = brake.to.y - brake.from.y;
			const B = Math.hypot(bx, by);
			const turn = n.v0! * Math.hypot(dx / L - bx / B, dy / L - by / B);
			assert.isAtMost(turn, 4 + 1e-6);
			checkRamp(d, brake);
			assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 3500), 1.5 - 1e-6);
		}
	});

	test("closeout drift leaves a reachable recovery run", () => {
		const spot = { x: 60, y: 25 };
		for (const y of [40.2, 40.3, 40.4]) {
			const d = defender(
				[
					closeout(),
					{ ...stand(1500, 3100, 60), from: spot, to: spot },
					{ ...run(3100, 4400, 60, 60), from: spot, to: { x: 60, y }, v0: 6 },
				],
				[contest],
			);
			const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
			const count = throughContests(tracks, shot);
			const exit = d.moves.at(-1)!;
			const distance = Math.hypot(exit.from.x - 60, exit.from.y - y);
			const peak = runShape(distance, (exit.t1 - exit.t0) / 1000, exit.v0).vc;
			assert.strictEqual(count, 1);
			assert.strictEqual(exit.t1, 4400);
			assert.isAtLeast(exit.t0, down);
			assert.isAtMost(runShape(y - 25, 1.3, 6).vc, 18);
			assert.isAtMost(peak, 18);
		}
	});

	test("a defender who stopped after landing starts recovery from rest", () => {
		const spot = { x: 60, y: 25 };
		const d = defender(
			[
				closeout(),
				{ ...stand(1500, 3100, 60), from: spot, to: spot },
				{ ...run(3100, 4400, 60, 70), from: spot, v0: 6 },
			],
			[contest],
		);
		const tracks = new Map([[1, shooterAt(60, 20)], [2, d]]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		const brake = d.moves.find((m) => m.t0 === down)!;
		const exit = d.moves.at(-1)!;
		assert.isBelow(brake.t1, exit.t0);
		assert.strictEqual(brake.v1, 0);
		assert.strictEqual(exit.v0, brake.v1);
	});

	test("a box-out straight after: stopped by the time it starts", () => {
		const d = defender(
			[
				closeout(),
				{
					...stand(1500, 4000, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
			],
			[contest, act(down + 150, down + 900, "boxOut")],
		);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		const stop = d.moves.find((m) => m.t0 >= down && m.v1 === 0)!;
		assert.isAtMost(stop.t1, down + 150);
	});

	for (const [x, y, angle] of [
		[60.75, 23.25, 1],
		[61.5, 24, 3.5],
		[58.5, 24, Math.PI - 3.5],
	] as const) {
		test(`late contest clears a drifting shooter at ${x}, ${y}`, () => {
			const delayed = shot.map((seg) => seg.kind === "fly"
				? { ...seg, t0: 4000, t1: 5000 }
				: seg);
			const shooter = shooterAt(x, y);
			shooter.acts.push(act(3500, 4500, "shoot", { jump: [0.2, 0.8, 1.4] }));
			// Upper-decile off-dribble drift through the defender's final step.
			const at = (t: number) => ({
				x: x + (4.5 * Math.cos(angle) * (t - 4000)) / 1000,
				y: y + (4.5 * Math.sin(angle) * (t - 4000)) / 1000,
			});
			shooter.moves = [{
				...run(3700, 4300, 60, 60),
				from: at(3700), to: at(4300), v0: 4.5, v1: 4.5,
			}];
			const d = defender(
				[{ ...closeout(), t0: 2200, t1: 3800 }],
				[{ ...contest, t0: 4220, t1: 4900 }],
			);
			const tracks = new Map([[1, shooter], [2, d]]);
			assert.strictEqual(throughContests(tracks, delayed), 1);
			assert.deepEqual(spotAt(d, 4000), { x: 60, y: 25 });
			if (angle !== 1) {
				const step = d.moves.find((m) => m.t0 === 4000)!;
				const air = d.moves.find((m) => m.t0 === step.t1)!;
				assert.isAbove(Math.abs(step.to.x - step.from.x), 0);
				assert.strictEqual(step.v1, air.v0);
				for (const axis of ["x", "y"] as const) {
					assert.closeTo(
						(step.to[axis] - step.from[axis]) / (step.t1 - step.t0),
						(air.to[axis] - air.from[axis]) / (air.t1 - air.t0),
						1e-9,
					);
				}
			}
			for (let t = 4000; t <= 4300; t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(d, t);
				assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5 - 1e-6);
			}
		});
	}

	test("a late closeout keeps its tracked pace into space the shooter vacates", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		const shooter = shooterAt(60, 22.25);
		shooter.acts.push(act(3500, 4500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		// Upper-decile drift away from the closeout, braking after landing.
		const at = (t: number) => ({ x: 60, y: 22.25 - 4.5 * (t - 4000) / 1000 });
		shooter.moves = [
			{ ...run(3700, 4300, 60, 60), from: at(3700), to: at(4300), v0: 4.5, v1: 4.5 },
			{ ...run(4300, 4600, 60, 60), from: at(4300), to: at(4450), steady: true, v0: 4.5, v1: 0 },
		];
		const d = defender(
			[{ ...closeout(), t0: 2200, t1: 3800 }],
			[{ ...contest, t0: 4220, t1: 4900 }],
		);
		assert.strictEqual(throughContests(new Map([[1, shooter], [2, d]]), delayed), 1);
		assert.deepEqual(spotAt(d, 4000), { x: 60, y: 25 });
		// This defender draws the tenth percentile for a held jumper.
		assert.strictEqual(d.moves.find((m) => m.t1 === 4000)!.v1, 2);
		for (let t = 3700; t <= 5400; t += 5) {
			const a = spotAt(shooter, t);
			const b = spotAt(d, t);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5 - 1e-6);
		}
	});

	test("a second jump cannot displace the contest airborne at release", () => {
		const later = act(2390, 3000, "contest", {
			quiet: true,
			jump: [0.01, 0.9, 1.46],
		});
		const solve = (acts: Act[]) => {
			const d = defender([closeout()], acts);
			const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			return d.moves;
		};
		assert.deepEqual(solve([later, contest]), solve([contest, later]));
	});

	test("a longer contest windup preserves the same jump through release", () => {
		const solve = (start: number) => {
			const duration = contest.t1 - start;
			const jump: Act = {
				...contest,
				t0: start,
				jump: [(off - start) / duration, (down - start) / duration, 1.46],
			};
			const d = defender([closeout()], [jump]);
			const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			return d;
		};
		const reference = solve(contest.t0);
		for (const start of [1600, 1599, 1500]) {
			const d = solve(start);
			for (const t of [off, 2000, down]) {
				const a = spotAt(reference, t);
				const b = spotAt(d, t);
				assert.closeTo(a.x, b.x, 1e-6);
				assert.closeTo(a.y, b.y, 1e-6);
			}
		}
	});

	test("a contest already landed at release keeps its recovery", () => {
		const d = defender([closeout()], [
			act(1600, 2100, "contest", { jump: [0.1, 0.8, 1.46] }),
		]);
		const before = structuredClone(d.moves);
		const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
		assert.strictEqual(throughContests(tracks, shot), 0);
		assert.deepEqual(d.moves, before);
	});

	test("release-time closeouts solve each defender's approach independently", () => {
		const approach = (distance: number) => {
			const d = defender(
				[{ ...closeout(), from: { x: 60, y: 25 + distance }, t0: 1000, t1: 2000 }],
				[{ ...contest, t0: 1935.4, t1: 2615.4 }],
			);
			const tracks = new Map([[1, shooterAt(60, 15)], [2, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			const step = d.moves[0]!;
			assert.strictEqual(step.t1, 2000);
			assert.deepEqual(spotAt(d, 2000), { x: 60, y: 25 });
			assert.strictEqual(step.v1, d.moves[1]!.v0);
			return step;
		};
		const short = approach(1.5);
		const long = approach(3);
		assert.isBelow(long.t0, short.t0);
		assert.deepEqual(approach(1.5), short);
	});

	test("an early closeout can follow a retreating shooter at the unobstructed pace", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		const pace = (y: number, pid = 4, contestStart = 3740, approach = { ...closeout(), t0: 2200 }, x = 60, angle = -Math.PI / 2, tight = false) => {
			const shooter = shooterAt(x, y);
			shooter.acts.push(act(3500, 4500, "shoot", { jump: [0.2, 0.8, 1.4] }));
			// Upper-decile off-dribble drift, then braking to rest.
			const at = (t: number) => ({
				x: x + 4.5 * Math.cos(angle) * (t - 4000) / 1000,
				y: y + 4.5 * Math.sin(angle) * (t - 4000) / 1000,
			});
			shooter.moves = [
				{
					...run(3700, 4300, 60, 60),
					from: at(3700), to: at(4300), v0: 4.5, v1: 4.5,
				},
				{
					...run(4300, 4600, 60, 60),
					from: at(4300), to: at(4450), steady: true, v0: 4.5, v1: 0,
				},
			];
			const d = defender(
				[{ ...approach, t1: contestStart === 3740 ? 3800 : 4000 }],
				[{ ...contest, t0: contestStart, t1: contestStart + 680 }],
			);
			d.pid = pid;
			assert.strictEqual(throughContests(new Map([[1, shooter], [pid, d]]), delayed), 1);
			const release = spotAt(d, 4000);
			assert.closeTo(release.x, 60, 1e-9);
			assert.closeTo(release.y, 25, 1e-9);
			const initial = Math.hypot(approach.from.x - at(3700).x, approach.from.y - at(3700).y);
			for (let t = 3700; t <= 5400; t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(d, t);
				const clearance = tight && t < 4000 ? initial : 1.5;
				assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), clearance - 1e-6);
			}
			return d.moves.find((m) => m.t1 === Math.min(4000, contestStart + 0.095 * 680))!.v1!;
		};
		// Already tight at lift. Keep that gap, then clear the entire flight.
		assert.isAbove(pace(23.45, 4, 3935.4, {
			...closeout(), from: { x: 60, y: 26.1 }, t0: 3000,
		}, 60, -1.6, true), 0);
		// At release-time takeoff both extreme paces block the rising shooter.
		assert.isAbove(pace(23.25, 4, 3935.4, {
			...closeout(), from: { x: 60, y: 26.1 }, t0: 3000,
		}, 60, -1.6), 0);
		// Waiting for the short last step would put him in the shooter's path.
		assert.isAbove(pace(25.1, 4, 3935.4, {
			...closeout(), from: { x: 60, y: 26.1 }, t0: 3000,
		}, 61.9, -1.2), 0);
		// With takeoff after release the approach must follow the rise too.
		assert.isAbove(pace(23.5, 2, 3990), 0);
		// Takeoff exactly at release still has a grounded approach.
		assert.isAbove(pace(23.5, 2, 4000 - 0.095 * 680), 0);
		// The defender begins the final step after the shooter lifts.
		assert.isAbove(pace(23.5, 2, 4000 - 0.095 * 680, {
			...closeout(), t0: 3740, from: { x: 60, y: 26.5 },
		}), 0);
		assert.strictEqual(pace(21.25), pace(15));
		// At minimum release spacing the slower draw would overlap
		// during the rise. Match the retreat within held-shot quantiles.
		// The shooter lifts first. Clearance at contest takeoff alone
		// misses the overlap on the defender’s last ground step.
		pace(23, 2);
		const matched = pace(23.5, 2);
		assert.isAbove(matched, pace(15, 2));
		assert.isAtMost(matched, 10.4);
		// A straight match fails the landing checks. A bent path
		// needs more total speed for the same component toward the shooter.
		const bent = pace(23.5, 6);
		assert.isAbove(bent, 4.5);
		assert.isAtMost(bent, 10.4);
		// A faster draw at tighter spacing needs a slower approach.
		// Keep the whole rise clear rather than freezing at release.
		const reduced = pace(23.25, 6);
		assert.isAbove(reduced, 0);
		assert.isBelow(reduced, pace(15, 6));
	});

	test("a defender in flight clears the shooter's landing brake", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		// Upper-decile drift, then constant braking from touchdown to rest.
		const speed = 4.5;
		const at = (t: number) => ({
			x: 60.25 + (speed * Math.cos(1) * (t - 4000)) / 1000,
			y: 22.25 + (speed * Math.sin(1) * (t - 4000)) / 1000,
		});
		const shooter = shooterAt(60.25, 22.25);
		shooter.acts.push(act(3500, 4500, "shoot", { jump: [0.2, 0.8, 1.4] }));
		shooter.moves = [
			{
				...run(3700, 4300, 60, 60),
				from: at(3700), to: at(4300), v0: speed, v1: speed,
			},
			{
				...run(4300, 4600, 60, 60),
				from: at(4300), to: at(4450), steady: true, v0: speed, v1: 0,
			},
		];
		const d = defender(
			[{ ...closeout(), t0: 2200, t1: 3800 }],
			[{ ...contest, t0: 3940, t1: 4620 }],
		);
		const tracks = new Map([[1, shooter], [2, d]]);
		assert.strictEqual(throughContests(tracks, delayed), 1);
		assert.deepEqual(spotAt(d, 4000), { x: 60, y: 25 });
		for (let t = 4000; t <= 4600; t++) {
			const a = spotAt(shooter, t);
			const b = spotAt(d, t);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5 - 1e-6);
		}
	});

	test("a set defender changes sides before conceding space to a drifting pull-up", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		for (const [y, angle] of [[22.5, 2.4], [23.25, -2.4]] as const) {
			// Upper-decile off-dribble horizontal drift.
			const at = (t: number) => ({
				x: 60 + (4.5 * Math.cos(angle) * (t - 4000)) / 1000,
				y: y + (4.5 * Math.sin(angle) * (t - 4000)) / 1000,
			});
			const shooter = shooterAt(60, y);
			shooter.acts.push(act(3500, 4500, "shoot", { jump: [0.2, 0.8, 1.4] }));
			shooter.moves = [{
				...run(3700, 4300, 60, 60),
				from: at(3700), to: at(4300), v0: 4.5, v1: 4.5,
			}];
			const point = { x: 60, y: 25 };
			const d = defender(
				[
					{ ...closeout(), from: { x: 70, y: 30 }, to: point },
					{ ...stand(1500, 6000, 60), from: point, to: point },
				],
				[{ ...contest, t0: 3740, t1: 4420 }],
			);
			const tracks = new Map([[1, shooter], [2, d]]);
			assert.strictEqual(throughContests(tracks, delayed), 1);
			const release = spotAt(d, 4000);
			assert.isBelow(Math.hypot(release.x - 60, release.y - 25), 1e-6);
			for (let t = 3805; t <= 4500; t++) {
				const a = spotAt(shooter, t);
				const b = spotAt(d, t);
				assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5 - 1e-6);
			}
		}
	});

	test("a set defender can mirror a closeout blocked by either sideline", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		for (const y of [1.75, 48.25]) {
			const point = { x: 60, y };
			const from = { x: 50, y: y < 25 ? 1 : 49 };
			const d = defender(
				[
					{ ...closeout(), from, to: point },
					{ ...stand(1500, 6000, 60), from: point, to: point },
				],
				[{ ...contest, t0: 3740, t1: 4420 }],
			);
			const tracks = new Map([[1, shooterAt(65, y)], [2, d]]);
			assert.strictEqual(throughContests(tracks, delayed), 1);
			const release = spotAt(d, 4000);
			assert.isBelow(Math.hypot(release.x - 60, release.y - y), 1e-6);
			assert.isBelow(Math.abs(d.moves[0]!.to.y - 25), Math.abs(y - 25));
			for (const m of d.moves) {
				assert.isAtLeast(m.to.y, 1);
				assert.isAtMost(m.to.y, 49);
			}
			assert.isAtLeast(nearestTo(d, { x: 65, y }, 4000, 6000), 1.5 - 1e-6);
		}
	});

	test("a long stand spanning takeoff still allows a closeout through release", () => {
		const delayed = shot.map((seg) => seg.kind === "fly"
			? { ...seg, t0: 4000, t1: 5000 }
			: seg);
		const point = { x: 60, y: 25 };
		const d = defender(
			[closeout(), { ...stand(1500, 6000, 60), from: point, to: point }],
			[{ ...contest, t0: contest.t0 + 2000, t1: contest.t1 + 2000 }],
		);
		const tracks = new Map([[1, shooterAt(60, 20)], [2, d]]);
		assert.strictEqual(throughContests(tracks, delayed), 1);
		const release = spotAt(d, 4000);
		assert.isBelow(Math.hypot(release.x - 60, release.y - 25), 1e-6);
		const flight = d.moves.find((m) => m.t0 === off + 2000)!;
		assert.isAtLeast(flight.v0!, 1.5);
		assert.strictEqual(flight.v0, flight.v1);
		assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 4000, 6000), 1.5 - 1e-6);
		assert.strictEqual(d.moves.at(-1)!.t1, 6000);
		for (let i = 1; i < d.moves.length; i++) {
			assert.isAtMost(d.moves[i - 1]!.t1, d.moves[i]!.t0);
			assert.deepEqual(d.moves[i - 1]!.to, d.moves[i]!.from);
		}
	});

	for (const steady of [false, true]) {
		test(`a relocated contest setup uses the wait before the closeout (steady=${steady})`, () => {
			for (const x of [59, 60, 61]) {
				const d = defender([
					{ ...closeout(), steady, from: { x, y: 23 }, t1: 200 },
					{ ...stand(200, 4000, 60), from: { x: 60, y: 25 }, to: { x: 60, y: 25 } },
				], [contest]);
				const tracks = new Map([[1, shooterAt(60, 20)], [2, d]]);
				assert.strictEqual(throughContests(tracks, shot), 1);
				const setup = d.moves[0]!;
				const distance = Math.hypot(setup.to.x - x, setup.to.y - 23);
				assert.strictEqual(setup.steady, steady);
				assert.isAtMost((steady ? evenShape : runShape)(distance, (setup.t1 - setup.t0) / 1000).vc, 18);
				assert.isAtLeast(d.moves[1]!.t0, setup.t1);
				const release = spotAt(d, 2000);
				assert.isBelow(Math.hypot(release.x - 60, release.y - 25), 1e-6);
			}
		});
	}

	test("stood on his spot a long while for it: stood a step further off, and in through it", () => {
		const d = defender(
			[
				{ ...closeout(), t1: 500 },
				{
					...stand(500, 4000, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
			],
			[contest],
		);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		// (On the play's spot as it leaves his hands, still coming.)
		const R = spotAt(d, 2000);
		assert.isBelow(Math.hypot(R.x - 60, R.y - 25), 1e-6);
		const into = d.moves.find((m) => m.t1 === off)!;
		assert.isAtLeast(into.v1!, 1.5);
		// (Stood further off him before it, not on the spot.)
		const B = spotAt(d, 1000);
		assert.isAtLeast(Math.hypot(B.x - 60, B.y - 20), 5 + 1);
		assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 4000), 1.5 - 1e-6);
	});

	test("a contest preserves the approach speed budget", () => {
		for (const start of [975, 1000, 1025, 1050, 1100, 1125]) {
			for (const explicit of [false, true]) {
				const approach = { ...closeout(), t0: start, t1: 2000 };
				const wait = { ...stand(0, start, 60), from: approach.from, to: approach.from };
				const d = defender(explicit ? [wait, approach] : [approach], [contest]);
				const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
				assert.isAtMost(runShape(10, (2000 - start) / 1000).vc, 18);
				assert.strictEqual(throughContests(tracks, shot), 1);
				const step = d.moves.find((m) => m.t1 === off)!;
				const distance = Math.hypot(step.to.x - step.from.x, step.to.y - step.from.y);
				const peak = runShape(distance, (off - step.t0) / 1000, step.v0, step.v1).vc;
				assert.isAtMost(peak, 18);
				assert.isBelow(step.t0, start);
				if (explicit) {
					assert.strictEqual(wait.t1, step.t0);
				}
				assert.closeTo(spotAt(d, 2000).y, 25, 1e-6);
			}
		}
	});

	test("phase boundaries in a stationary wait preserve the post-box-out closeout", () => {
		const approach = { ...closeout(), t0: 1100, t1: 2000 };
		const wait = (t0: number, t1: number) => ({
			...stand(t0, t1, 60), from: approach.from, to: approach.from,
		});
		const d = defender(
			[wait(0, 950), wait(950, 1050), wait(1050, 1100), approach],
			[act(400, 800, "boxOut"), contest],
		);
		const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		const step = d.moves.find(m => m.t1 === off)!;
		const distance = Math.hypot(step.to.x - step.from.x, step.to.y - step.from.y);
		const peak = runShape(distance, (off - step.t0) / 1000, step.v0, step.v1).vc;
		assert.strictEqual(step.t0, 800);
		assert.strictEqual(d.moves.indexOf(step), 1);
		assert.strictEqual(d.moves[0]!.t1, step.t0);
		assert.isAtMost(peak, 18);
		assert.closeTo(spotAt(d, 2000).y, 25, 1e-6);
	});

	test("a repeat closeout can use recovery only after touchdown", () => {
		for (const flag of ["quiet", "flash"]) {
			const prior = act(200, 1200, "contest", {
				[flag]: true, jump: [0.1, 0.6, 1.4],
			});
			const d = defender(
				[{ ...closeout(), t0: 1100, t1: 2000 }],
				[prior, contest],
			);
			const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			assert.strictEqual(d.moves[0]!.t0, 800);
			assert.closeTo(spotAt(d, 2000).y, 25, 1e-6);
		}
	});

	test("closeouts use the free interval after the last planted action", () => {
		for (const end of [700, 800, 850, 900]) {
			const pins = [act(400, 650, "boxOut"), act(650, end, "boxOut")];
			for (const order of [pins, pins.toReversed()]) {
				const d = defender(
					[{ ...closeout(), t0: 1100, t1: 2000 }],
					[...order, act(end, 1100, "boxOut", { quiet: true }), contest],
				);
				const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
				assert.strictEqual(throughContests(tracks, shot), 1);
				const step = d.moves[0]!;
				const distance = Math.hypot(step.to.x - step.from.x, step.to.y - step.from.y);
				const peak = runShape(distance, (step.t1 - step.t0) / 1000, step.v0, step.v1).vc;
				assert.strictEqual(step.t0, end);
				assert.isAtMost(peak, 18);
				assert.closeTo(spotAt(d, 2000).y, 25, 1e-6);
			}
		}
	});

	test("a prior box-out keeps the closeout from launching early", () => {
		const d = defender(
			[{ ...closeout(), t0: 1100, t1: 2000 }],
			[act(500, 1100, "boxOut"), contest],
		);
		const tracks = new Map([[1, shooterAt(60, 20.3)], [2, d]]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		assert.strictEqual(d.moves[0]!.t0, 1100);
	});

	for (const anim of ["run", "shuffle", "closeout"] as const) {
		test(`a late contest from a ${anim} preserves release spacing and takeoff speed`, () => {
			const late = { ...contest, t0: 2140, t1: 2820 };
			const lift = late.t0 + 0.095 * 680;
			const d = defender(
				[
					{ ...closeout(), anim, t0: 1200, t1: 2200 },
					{
						...stand(2200, 4000, 60),
						from: { x: 60, y: 25 },
						to: { x: 60, y: 25 },
					},
				],
				[late],
			);
			const R0 = spotAt(d, 2000);
			const releaseY = 35 - alongShape(runShape(10, 1), 0.8);
			const tracks = new Map([
				[1, shooterAt(60, 20)],
				[2, d],
			]);
			assert.strictEqual(throughContests(tracks, shot), 1);
			// (Where the play's run had him as it leaves the shooter's hands.)
			const R = spotAt(d, 2000);
			assert.closeTo(R.y, releaseY, 1e-6);
			assert.isBelow(Math.hypot(R.x - R0.x, R.y - R0.y), 1e-6);
			const into = d.moves.find((m) => m.t1 === lift)!;
			assert.strictEqual(into.t0, 2000);
			assert.strictEqual(into.v0, into.v1);
			assert.strictEqual(d.moves.find((m) => m.t1 === 2000)!.v1, into.v0);
			assert.isAtLeast(into.v1!, 1.5);
			const air = d.moves.find((m) => m.t0 === lift)!;
			assert.strictEqual(air.t1, late.t0 + 0.955 * 680);
			assert.strictEqual(air.v0, into.v1);
			assert.strictEqual(air.v1, into.v1);
			assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 4000), 1.5 - 1e-6);
		});
	}
	test("still on his way to his spot as he goes up: in through it, not stopped in the air", () => {
		const d = defender(
			[
				{ ...closeout(), t0: 500, t1: off + 300 },
				{
					...stand(off + 300, 4000, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
			],
			[contest],
		);
		const R0 = spotAt(d, 2000);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		// (Where the play's run had him as it leaves the shooter's hands.)
		const R = spotAt(d, 2000);
		const approach = runShape(10, (off + 300 - 500) / 1000);
		assert.closeTo(R.y, 35 - alongShape(approach, 1.5), 1e-6);
		assert.isBelow(Math.hypot(R.x - R0.x, R.y - R0.y), 1e-6);
		const into = d.moves.find((m) => m.t1 === off)!;
		assert.isAtLeast(into.v1!, 1.5);
		const air = d.moves.find((m) => m.t0 === off)!;
		assert.strictEqual(air.t1, down);
		assert.strictEqual(air.v0, into.v1);
		assert.strictEqual(air.v1, into.v1);
		assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 4000), 1.5 - 1e-6);
	});

	test("his next run set off while he is still up: off on it once he is down", () => {
		const d = defender(
			[
				closeout(),
				{
					...stand(1500, off + 100, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
				{
					t0: off + 100,
					t1: 3500,
					from: { x: 60, y: 25 },
					to: { x: 66, y: 25 },
					anim: "run",
				},
				{
					...stand(3500, 4500, 66),
					from: { x: 66, y: 25 },
					to: { x: 66, y: 25 },
				},
			],
			[contest],
		);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		const [before, n, after] = d.moves.slice(-3);
		assert.deepEqual(n!.to, { x: 66, y: 25 });
		assert.isAtLeast(n!.t0, down);
		assert.strictEqual(before!.t1, n!.t0);
		assert.deepEqual(before!.to, n!.from);
		// (All of it that much later: he is only stood after it.)
		assert.closeTo(n!.t1 - n!.t0, 3500 - (off + 100), 1e-6);
		assert.strictEqual(after!.t0, n!.t1);
		assert.strictEqual(after!.t1, 4500);
		assert.isAtLeast(nearestTo(d, { x: 60, y: 20 }, 2000, 3500), 1.5 - 1e-6);
	});

	test("drifting in too near his spot to get going that fast: pulls up, then in", () => {
		const d = defender(
			[
				{
					t0: -400,
					t1: 300,
					from: { x: 60, y: 36 },
					to: { x: 60, y: 29 },
					anim: "run",
					v1: 8,
				},
				{ ...closeout(), t0: 300, from: { x: 60, y: 29 }, v0: 8 },
				{
					...stand(1500, 4000, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
			],
			[contest],
		);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 1);
		// (Pulled up from the pace he came at...)
		const brake = d.moves[1]!;
		assert.strictEqual(brake.t0, 300);
		assert.strictEqual(brake.v0, 8);
		assert.isNotOk(brake.v1);
		assert.isBelow(brake.to.y, 29);
		// (...and in from there, on the play's spot as it goes, still coming.)
		const into = d.moves.find((m) => m.t1 === off)!;
		assert.isNotOk(into.v0);
		assert.deepEqual(into.from, brake.to);
		assert.isAtLeast(into.v1!, 1.5);
		const R = spotAt(d, 2000);
		assert.isBelow(Math.hypot(R.x - 60, R.y - 25), 1e-6);
	});

	test("boxing out right up to it: as it was", () => {
		const d = defender(
			[
				{ ...closeout(), t1: 500 },
				{
					...stand(500, 4000, 60),
					from: { x: 60, y: 25 },
					to: { x: 60, y: 25 },
				},
			],
			[act(600, 1700, "boxOut"), contest],
		);
		const tracks = new Map([
			[1, shooterAt(60, 20)],
			[2, d],
		]);
		assert.strictEqual(throughContests(tracks, shot), 0);
		assert.strictEqual(d.moves.length, 2);
	});
});

describe("going up for a rebound on the move", () => {
	const shooter: Track = {
		...track([
			{
				t0: 0,
				t1: 4000,
				from: { x: 70, y: 30 },
				to: { x: 70, y: 30 },
				anim: "stand" as Move["anim"],
			},
		]),
		pid: 1,
		team: 0,
	};
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 1000,
			t1: 2000,
			from: { pid: 1 },
			to: { x: 88.75, y: 25, z: 10 },
		},
	];
	// (Up at 2000, the ball in his hands at the top of it, 2400.)
	const board = act(2000, 3100, "board", {
		jump: [250 / 1100, 550 / 1100, 2.4],
	});
	const off = 2000 + 250;
	const top = 2400;
	const rebounder = (moves: Move[], acts: Act[] = [board]): Track => ({
		...track(moves, acts),
		pid: 2,
		team: 1,
	});
	const pace = (tr: Track, t: number) => {
		const A = spotAt(tr, t - 10);
		const B = spotAt(tr, t + 10);
		return Math.hypot(B.x - A.x, B.y - A.y) / 0.02;
	};

	test("a run in stood for it goes on through it: on the play's spot at the top of his jump, still going", () => {
		const r = rebounder([run(1000, 1600, 74, 80), stand(1600, 4000, 80)]);
		const tracks = new Map([
			[1, shooter],
			[2, r],
		]);
		assert.strictEqual(throughBoards(tracks, ball), 1);
		const P = spotAt(r, top);
		assert.isBelow(Math.hypot(P.x - 80, P.y - 20), 1e-6);
		const into = r.moves.find((m) => m.t1 === off)!;
		assert.isAtLeast(into.v1!, 1.5);
		assert.isAbove(pace(r, top), 1.5);
		// (Never sooner off than the play had him.)
		assert.isAtLeast(r.moves[0]!.t0, 1000);
	});

	test("the shuffle onto the spot at the end of his run is taken in with it", () => {
		const r = rebounder([
			run(1000, 1500, 74, 79.6),
			run(1500, 1660, 79.6, 80),
			stand(1660, 4000, 80),
		]);
		const tracks = new Map([
			[1, shooter],
			[2, r],
		]);
		assert.strictEqual(throughBoards(tracks, ball), 1);
		const P = spotAt(r, top);
		assert.isBelow(Math.hypot(P.x - 80, P.y - 20), 1e-6);
		assert.isAbove(pace(r, top), 1.5);
	});

	test("up for it straight off a contest of his: as it was", () => {
		const r = rebounder(
			[run(1000, 1400, 74, 80), stand(1400, 4000, 80)],
			[act(1400, 2000, "contest", { jump: [0.1, 0.9, 1.5] }), board],
		);
		const tracks = new Map([
			[1, shooter],
			[2, r],
		]);
		assert.strictEqual(throughBoards(tracks, ball), 0);
		assert.strictEqual(r.moves.length, 2);
	});

	test("stood right on the spot all along: as it was", () => {
		const r = rebounder([stand(0, 4000, 80)]);
		const tracks = new Map([
			[1, shooter],
			[2, r],
		]);
		assert.strictEqual(throughBoards(tracks, ball), 0);
		assert.strictEqual(r.moves.length, 1);
	});
});

describe("in time for it", () => {
	// (Every move after the one before it, none of them overlapping.)
	const inOrder = (tr: Track) => {
		for (let i = 1; i < tr.moves.length; i++) {
			assert.isAtMost(tr.moves[i - 1]!.t1, tr.moves[i]!.t0 + 1e-6);
		}
	};
	const hack = act(2900, 3570, "hack", { jump: [0.12, 0.8, 0.3] });

	test("sent back for a foul the way he was going, quicker than a body turns: off for it sooner, pulling up first", () => {
		const tr = track(
			[run(0, 2000, 40, 60), run(2000, 3000, 60, 40), stand(3000, 5000, 40)],
			[hack],
		);
		assert.isTrue(inTime(tr, hack));
		inOrder(tr);
		const into = tr.moves.find((m) => m.t1 === 3000)!;
		// (Set off a good while sooner, from short of where the play had him
		// turn - and there on time.)
		assert.isAtMost(into.t0, 1500);
		assert.isBelow(into.from.x, 60);
		assert.strictEqual(into.to.x, 40);
		// (Pulling up first, still the way he was going.)
		const brake = tr.moves[tr.moves.indexOf(into) - 1]!;
		assert.isAtLeast(brake.to.x, brake.from.x);
		assert.strictEqual(brake.v1, 0);
		assert.strictEqual(brake.t1, into.t0);
		// (The rest as it was.)
		assert.strictEqual(tr.moves.at(-1)!.t0, 3000);
		assert.strictEqual(tr.moves[0]!.t0, 0);
	});

	test("a reach he has time for: as it was", () => {
		const reach = act(2900, 3300, "reach");
		const moves = [run(1000, 3000, 40, 50), stand(3000, 5000, 50)];
		const tr = track(
			moves.map((m) => ({ ...m })),
			[reach],
		);
		assert.isFalse(inTime(tr, reach));
		assert.deepEqual(tr.moves, moves);
	});

	test("in a screen till he sets off: as it was", () => {
		const late = act(2200, 2870, "hack", { jump: [0.12, 0.8, 0.3] });
		const moves = [stand(0, 1500, 60), run(1500, 2300, 60, 40)];
		const tr = track(
			moves.map((m) => ({ ...m })),
			[act(0, 1500, "screen"), late],
		);
		assert.isFalse(inTime(tr, late));
		assert.deepEqual(tr.moves, moves);
	});

	test("a loose ball grabbed on the move, not stood for", () => {
		const tr = track(
			[run(0, 1000, 40, 50), stand(1000, 3000, 50)],
			[act(1300, 1850, "snatch")],
		);
		const ball: BallSeg[] = [
			{
				kind: "fly",
				t0: 1000,
				t1: 1500,
				from: { x: 55, y: 20, z: 3 },
				to: { pid: 1 },
			},
			{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
		];
		assert.isAtLeast(throughReaches(new Map([[1, tr]]), ball), 1);
		inOrder(tr);
		const into = tr.moves.find((m) => m.t1 === 1500)!;
		assert.isAtLeast(into.v1!, 1.5);
		const P = spotAt(tr, 1500);
		assert.isBelow(Math.abs(P.x - 50), 2);
		// (Stopped on the play's spot after it.)
		assert.strictEqual(spotAt(tr, 2500).x, 50);
	});
});

describe("stood between two runs", () => {
	const inOrder = (tr: Track) => {
		for (let i = 1; i < tr.moves.length; i++) {
			assert.isAtMost(tr.moves[i - 1]!.t1, tr.moves[i]!.t0 + 1e-6);
		}
	};

	test("a beat stood between two runs the same way: the run in taken slower, on into the next without stopping", () => {
		const tr = track([
			run(0, 1000, 20, 30),
			stand(1000, 1600, 30),
			run(1600, 2600, 30, 40),
			stand(2600, 4000, 40),
		]);
		assert.strictEqual(throughStands(new Map([[1, tr]])), 1);
		inOrder(tr);
		const [a, b] = tr.moves;
		assert.strictEqual(a!.t1, 1600);
		assert.isAtLeast(a!.v1!, 1.5);
		assert.strictEqual(b!.t0, 1600);
		assert.strictEqual(b!.v0, a!.v1);
		// (Where the play has him, when it has him there.)
		assert.deepEqual(spotAt(tr, 1600), { x: 30, y: 20 });
		assert.strictEqual(spotAt(tr, 3000).x, 40);
	});

	test("back the way he came: in slower, planted a moment before he goes back", () => {
		const tr = track([
			run(0, 1000, 20, 30),
			stand(1000, 1700, 30),
			run(1700, 2700, 30, 20),
		]);
		assert.strictEqual(throughStands(new Map([[1, tr]])), 1);
		inOrder(tr);
		const a = tr.moves[0]!;
		assert.strictEqual(a.t1, 1500);
		assert.strictEqual(a.v1 ?? 0, 0);
		assert.strictEqual(tr.moves.find((m) => m.t0 === 1700)!.v0 ?? 0, 0);
	});

	test("stood a long while, or something of his in the stand: as it was", () => {
		const long = [
			run(0, 1000, 20, 30),
			stand(1000, 3000, 30),
			run(3000, 4000, 30, 40),
		];
		const t1 = track(long.map((m) => ({ ...m })));
		assert.strictEqual(throughStands(new Map([[1, t1]])), 0);
		assert.deepEqual(t1.moves, long);
		const busy = [
			run(0, 1000, 20, 30),
			stand(1000, 1600, 30),
			run(1600, 2600, 30, 40),
		];
		const t2 = track(
			busy.map((m) => ({ ...m })),
			[act(1100, 1400, "catch")],
		);
		assert.strictEqual(throughStands(new Map([[1, t2]])), 0);
		assert.deepEqual(t2.moves, busy);
	});
});

test("a drive around a defender reserves time for each leg before the pull-up", () => {
	for (const turn of [900, 1200, 2000, 2400, 2600]) {
		const drive = track([
			{
				...run(0, turn, 32, 32),
				from: { x: 32, y: 14 },
				anim: "dribble",
			},
			{ ...run(turn, 3600, 32, 22), anim: "dribble", v1: 5.7 },
			stand(3600, 4000, 22),
		]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [cut, attack] = drive.moves;
		assert.isAbove(cut!.t0, 0);
		assert.strictEqual(cut!.t1, attack!.t0);
		assert.strictEqual(attack!.t1, 3600);
		assert.strictEqual(attack!.v1, 5.7);
		assert.closeTo(cut!.t1 - cut!.t0, Math.min(turn, runMs(6, 18)), 1e-6);
		assert.closeTo(
			attack!.t1 - attack!.t0,
			Math.min(3600 - turn, runMs(10, 18, 0, 1, 5.7)),
			1e-6,
		);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("an unmarked waypoint keeps drive speed without erasing a plant", () => {
	for (const side of [-1, 0, 1]) {
		const drive = track([
			{
				...run(0, 1800, 38, 32),
				from: { x: 38, y: 20 + side * 2 },
				anim: "dribble",
			},
			{ ...run(1800, 3600, 32, 22), anim: "dribble", v1: 5.7 },
		]);
		const planted = structuredClone(drive);
		planted.moves[0]!.v1 = 0;
		assert.strictEqual(throughDrives(new Map([[1, planted]])), 1);
		assert.strictEqual(planted.moves[0]!.v1, 0);
		assert.strictEqual(throughDrives(new Map([[1, drive]])), 1);
		const [a, b] = drive.moves;
		assert.isAbove(a!.v1 ?? 0, 0);
		assert.strictEqual(a!.v1, b!.v0);
		assert.strictEqual(a!.t1, b!.t0);
		assert.strictEqual(b!.t1, 3600);
		assert.strictEqual(b!.v1, 5.7);
		const L = Math.hypot(6, side * 2);
		assert.isAtMost(a!.v1! * Math.sqrt(2 - 12 / L), 4 + 1e-6);
		if (!side) {
			assert.closeTo(3600 - a!.t0, runMs(16, 18, 0, 1, 5.7), 0.01);
		}
	}
});

test("a delayed restart keeps the hard stop on its original beat", () => {
	for (const incoming of [true, false]) {
		const drive = track([
			{ ...run(0, 900, 38, 32), anim: "dribble", v1: incoming ? 0 : undefined },
			{ ...run(900, 2700, 32, 22), anim: "dribble", v0: incoming ? undefined : 0, v1: 5.7 },
		]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [stop, restart] = drive.moves;
		assert.strictEqual(stop!.t1, 900);
		assert.isAbove(restart!.t0, stop!.t1);
		assert.strictEqual(spotAt(drive, 900).x, 32);
		assert.strictEqual(restart!.t1, 2700);
		assert.strictEqual(restart!.v1, 5.7);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a drive enters a paced final dribble without stopping at the cut", () => {
	for (const side of [-1, 0, 1]) {
		const drive = track([
			{
				...run(0, 1800, 38, 32),
				from: { x: 38, y: 20 + side * 2 },
				anim: "dribble",
			},
			{ ...run(1800, 3600, 32, 22), anim: "dribble", v0: 5.7, v1: 4.8 },
		]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [cut, attack] = drive.moves;
		const duration = (cut!.t1 - cut!.t0) / 1000;
		const incoming = runShape(Math.hypot(6, side * 2), duration, 0, cut!.v1);
		assert.closeTo(paceAlong(incoming, duration), 5.7, 1e-6);
		assert.strictEqual(cut!.v1, attack!.v0);
		assert.strictEqual(cut!.t1, attack!.t0);
		assert.strictEqual(attack!.t1, 3600);
		assert.strictEqual(attack!.v1, 4.8);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a drive carries the same pace specified on either side of a cut", () => {
	for (const side of [-8, 0, 8]) {
		for (const turn of [300, 600, 1800, 3000, 3300]) {
			const drive = track([
				{
					...run(0, turn, 38, 32),
					from: { x: 38, y: 20 + side },
					anim: "dribble",
					v1: 5.7,
				},
				{ ...run(turn, 3600, 32, 22), anim: "dribble", v1: 4.8 },
			]);
			const paired = structuredClone(drive);
			paired.moves[1]!.v0 = 5.7;
			const both = new Map([[1, paired]]);
			const expected = structuredClone(drive);
			delete expected.moves[0]!.v1;
			expected.moves[1]!.v0 = 5.7;
			const tracks = new Map([[1, drive]]);
			assert.strictEqual(throughDrives(new Map([[1, expected]])), 1);
			assert.strictEqual(throughDrives(tracks), 1);
			assert.strictEqual(throughDrives(both), 1);
			assert.deepEqual(paired.moves, expected.moves);
			assert.strictEqual(throughDrives(both), 0);
			assert.deepEqual(drive.moves, expected.moves);
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("a short first step builds into a paced drive without a speed jump", () => {
	for (const side of [-0.125, 0, 0.125]) {
		const drive = track([
			{
				...run(0, 600, 32.25, 32),
				from: { x: 32.25, y: 20 + side },
				anim: "dribble",
			},
			{ ...run(600, 3600, 32, 22), anim: "dribble", v0: 5.7, v1: 4.8 },
		]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [step, attack] = drive.moves;
		const duration = (step!.t1 - step!.t0) / 1000;
		const approach = runShape(Math.hypot(0.25, side), duration, 0, step!.v1);
		const remaining = (attack!.t1 - attack!.t0) / 1000;
		const exit = runShape(10, remaining, attack!.v0, attack!.v1);
		assert.closeTo(paceAlong(approach, duration), paceAlong(exit, 0), 1e-6);
		assert.isAbove(attack!.v0!, 0);
		assert.isBelow(attack!.v0!, 5.7);
		assert.isAtLeast(exit.vc, 5.7);
		assert.closeTo(paceAlong(exit, remaining), 4.8, 1e-6);
		assert.strictEqual(step!.t1, attack!.t0);
		assert.strictEqual(attack!.t1, 3600);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a matched dribble does not hide the next change of pace before pickup", () => {
	for (const [before, after] of [[5.7, 4.8], [4.8, 5.7]] as const) {
		const drive = track([
			{ ...run(0, 1200, 40, 34), anim: "dribble", v1: before },
			{ ...run(1200, 2400, 34, 28), anim: "dribble", v0: before, v1: before },
			{ ...run(2400, 3600, 28, 22), anim: "dribble", v0: after, v1: 4.8 },
		]);
		const tracks = new Map([[1, drive]]);
		throughDrives(tracks);
		const [first, middle, last] = drive.moves;
		assert.strictEqual(middle!.v1, last!.v0);
		assert.strictEqual(first!.v1, before);
		assert.strictEqual(middle!.v0, before);
		assert.strictEqual(first!.t1, middle!.t0);
		assert.strictEqual(middle!.t1, last!.t0);
		assert.strictEqual(last!.t1, 3600);
		for (const m of drive.moves) {
			const shape = runShape(6, (m.t1 - m.t0) / 1000, m.v0, m.v1);
			assert.closeTo(shape.v0, m.v0 ?? 0, 1e-6);
			assert.closeTo(shape.v1, m.v1!, 1e-6);
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("changing dribble pace takes distance on either side of a continuous cut", () => {
	// SportVU pull-up medians as inputs in both orders, not a prescribed turn speed.
	for (const [before, after] of [[5.7, 4.8], [4.8, 5.7]] as const) {
		for (const side of [-8, 0, 8]) {
			const drive = track([
				{
					...run(0, 1800, 38, 32),
					from: { x: 38, y: 20 + side },
					anim: "dribble",
					v1: before,
				},
				{ ...run(1800, 3600, 32, 22), anim: "dribble", v0: after, v1: 4.8 },
			]);
			const tracks = new Map([[1, drive]]);
			throughDrives(tracks);
			const [cut, attack] = drive.moves;
			const length = Math.hypot(6, side);
			const dt = (cut!.t1 - cut!.t0) / 1000;
			const incoming = runShape(length, dt, 0, cut!.v1);
			const remaining = (attack!.t1 - attack!.t0) / 1000;
			const outgoing = runShape(10, remaining, attack!.v0, attack!.v1);
			const speed = paceAlong(incoming, dt);
			assert.closeTo(speed, paceAlong(outgoing, 0), 1e-6);
			assert.isAbove(speed, 0);
			assert.isAtMost(speed, Math.min(before, after) + 1e-6);
			assert.isAtMost(speed * Math.sqrt(2 - 12 / length), 4 + 1e-6);
			assert.strictEqual(cut!.t1, attack!.t0);
			assert.strictEqual(attack!.t1, 3600);
			assert.closeTo(paceAlong(outgoing, remaining), 4.8, 1e-6);
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("a sharp drive slows at the turn and regains pace before pickup", () => {
	for (const [side, exit] of [[-8, 4.8], [-6, 4.8], [6, 4.8], [8, 4.8], [6, 0]] as const) {
		const drive = track([
			{
				...run(0, 1800, 38, 32),
				from: { x: 38, y: 20 + side },
				anim: "dribble",
			},
			{ ...run(1800, 3600, 32, 22), anim: "dribble", v0: 5.7, v1: exit },
		]);
		const matched = structuredClone(drive);
		matched.moves[0]!.v1 = 5.7;
		const paired = new Map([[1, matched]]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		// Matching scalar speeds can still violate the vector turn limit.
		assert.strictEqual(throughDrives(paired), 1);
		assert.deepEqual(matched.moves, drive.moves);
		assert.strictEqual(throughDrives(paired), 0);
		const [cut, attack] = drive.moves;
		const speed = attack!.v0!;
		assert.isAbove(speed, 0);
		assert.isBelow(speed, 5.7);
		assert.strictEqual(cut!.v1, speed);
		assert.isAtMost(speed * Math.sqrt(2 - 12 / Math.hypot(6, side)), 4 + 1e-6);
		assert.strictEqual(cut!.t1, attack!.t0);
		assert.strictEqual(attack!.t1, 3600);
		const duration = (3600 - attack!.t0) / 1000;
		const shape = runShape(10, duration, speed, attack!.v1);
		assert.isAtLeast(shape.vc, 5.7);
		assert.closeTo(paceAlong(shape, duration), exit, 1e-6);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a paced leg cannot force a carry across a plant, reversal or short stop", () => {
	for (const [side, distance, entry] of [[0, 10, 0], [12, 10, 5.7], [0, 0.25, 5.7]] as const) {
		const drive = track([
			{
				...run(0, 1800, 38, 32),
				from: { x: 38, y: 20 + side },
				anim: "dribble",
			},
			{ ...run(1800, 3600, 32, 32 - distance), anim: "dribble", v0: entry, v1: 0 },
		]);
		throughDrives(new Map([[1, drive]]));
		assert.strictEqual(drive.moves[0]!.v1 ?? 0, 0);
		assert.strictEqual(drive.moves[1]!.v0, entry);
	}
});

test("a drive brakes across short final legs into the scheduled pickup", () => {
	const drive = track([
		{ ...run(0, 2000, 38, 24), anim: "dribble" },
		{ ...run(2000, 2600, 24, 23), anim: "dribble" },
		{ ...run(2600, 3200, 23, 22), anim: "dribble", v1: 5.7 },
	]);
	const tracks = new Map([[1, drive]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const [a, b, c] = drive.moves;
	assert.isAbove(a!.v1!, b!.v1!);
	assert.isAbove(b!.v1!, c!.v1!);
	assert.strictEqual(c!.v1, 5.7);
	assert.strictEqual(c!.t1, 3200);
	assert.closeTo(3200 - a!.t0, runMs(16, 18, 0, 1, 5.7), 0.01);
	for (const m of drive.moves) {
		const shape = runShape(m.from.x - m.to.x, (m.t1 - m.t0) / 1000, m.v0, m.v1);
		assert.closeTo(shape.v0, m.v0 ?? 0, 1e-6);
		assert.closeTo(shape.v1, m.v1!, 1e-6);
	}
	assert.strictEqual(throughDrives(tracks), 0);
});

test("a drive already at pace carries through a waypoint without delaying pickup", () => {
	for (const side of [-1, 0, 1]) {
		const drive = track([
			{
				...run(0, 750, 38, 32),
				from: { x: 38, y: 20 + side * 2 },
				anim: "dribble",
			},
			{ ...run(750, 1600, 32, 22), anim: "dribble", v1: 5.7 },
		]);
		const tracks = new Map([[1, drive]]);
		const planted = structuredClone(drive);
		planted.moves[0]!.v1 = 0;
		assert.strictEqual(throughDrives(new Map([[1, planted]])), 0);
		assert.strictEqual(planted.moves[0]!.v1, 0);
		throughDrives(tracks);
		const [a, b] = drive.moves;
		const incoming = runShape(Math.hypot(6, side * 2), 0.75, 0, a!.v1);
		const outgoing = runShape(10, 0.85, b!.v0, b!.v1);
		assert.isAbove(paceAlong(incoming, 0.75), 0);
		assert.closeTo(paceAlong(incoming, 0.75), paceAlong(outgoing, 0), 1e-6);
		assert.closeTo(paceAlong(outgoing, 0.85), 5.7, 1e-6);
		assert.strictEqual(a!.t0, 0);
		assert.strictEqual(a!.t1, 750);
		assert.strictEqual(b!.t0, 750);
		assert.strictEqual(b!.t1, 1600);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a continuous drive shares time across unevenly spaced waypoints", () => {
	for (const [waypoint, pickup] of [
		[300, 3400],
		[2800, 3400],
		[300, 1600],
		[300, 1400],
		[1100, 1600],
	] as const) {
		const drive = track([
			{ ...run(0, waypoint, 38, 32), anim: "dribble" },
			{ ...run(waypoint, pickup, 32, 22), anim: "dribble", v1: 5.7 },
		]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [a, b] = drive.moves;
		assert.strictEqual(a!.t1, b!.t0);
		assert.strictEqual(b!.t1, pickup);
		assert.strictEqual(b!.v1, 5.7);
		for (const m of drive.moves) {
			const shape = runShape(m.from.x - m.to.x, (m.t1 - m.t0) / 1000, m.v0, m.v1);
			assert.isAtMost(shape.vc, 18 + 1e-6);
			assert.closeTo(shape.v0, m.v0 ?? 0, 1e-6);
			assert.closeTo(shape.v1, m.v1!, 1e-6);
		}
		if (pickup === 1400) {
			// Even the entire surplus cannot cover the first leg.
			assert.closeTo(b!.t1 - b!.t0, runMs(10, 18, b!.v0!, 1, 5.7), 1e-6);
		}
		if (pickup <= 1600) {
			assert.strictEqual(a!.t0, 0);
		} else {
			assert.closeTo(pickup - a!.t0, runMs(16, 18, 0, 1, 5.7), 0.01);
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a rushed drive shares the clock through a moving cut without shifting pickup", () => {
	for (const [offset, pickup, cutSpeed] of [[8, 1600, 4.8], [4, 1300, 5.7]] as const) {
		for (const side of [-offset, offset]) {
			for (const turn of [300, pickup - 200]) {
				const drive = track([
					{
						...run(0, turn, 38, 32), from: { x: 38, y: 20 + side },
						anim: "dribble", v1: cutSpeed,
					},
					{ ...run(turn, pickup, 32, 22), anim: "dribble", v0: cutSpeed, v1: 4.8 },
				]);
				const tracks = new Map([[1, drive]]);
				assert.strictEqual(throughDrives(tracks), 1);
				const [a, b] = drive.moves;
				assert.strictEqual(a!.t0, 0);
				assert.strictEqual(a!.t1, b!.t0);
				assert.strictEqual(b!.t1, pickup);
				assert.strictEqual(a!.v1, b!.v0);
				assert.strictEqual(b!.v1, 4.8);
				for (const leg of drive.moves) {
					const distance = Math.hypot(leg.from.x - leg.to.x, leg.from.y - leg.to.y);
					const shape = runShape(distance, (leg.t1 - leg.t0) / 1000, leg.v0, leg.v1);
					assert.isAtMost(shape.vc, 18);
					assert.strictEqual(shape.v0, leg.v0 ?? 0);
					assert.strictEqual(shape.v1, leg.v1);
				}
				assert.strictEqual(throughDrives(tracks), 0);
			}
		}
	}
});

test("running catches share time through a cut without delaying the catch or pickup", () => {
	for (const side of [-8, 8]) {
		const catchPoint = { x: 38, y: 20 + side };
		const approach = {
			...run(0, 1000, 44, 38), from: { x: 44, y: 20 + 2 * side },
			to: catchPoint, v1: 4.8,
		};
		for (const turn of [300, 900]) {
			const drive = track([
				approach,
				{ ...run(1000, 1000 + turn, 38, 32), from: catchPoint, anim: "dribble", v0: 4.8, v1: 4.8 },
				{ ...run(1000 + turn, 2600, 32, 22), anim: "dribble", v0: 4.8, v1: 4.8 },
			], [act(800, 1000, "catch")]);
			const tracks = new Map([[1, drive]]);
			throughDrives(tracks);
			const [, a, b] = drive.moves;
			assert.strictEqual(a!.t0, 1000);
			assert.strictEqual(a!.t1, b!.t0);
			assert.strictEqual(b!.t1, 2600);
			assert.strictEqual(a!.v0, 4.8);
			assert.strictEqual(a!.v1, b!.v0);
			assert.strictEqual(b!.v1, 4.8);
			for (const leg of [a!, b!]) {
				const shape = runShape(10, (leg.t1 - leg.t0) / 1000, leg.v0, leg.v1);
				assert.strictEqual(shape.v0, leg.v0);
				assert.strictEqual(shape.v1, leg.v1);
				assert.isAtMost(shape.vc, 18);
			}
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("a rejected cut adjustment still permits a continuous catch on the original clock", () => {
	for (const side of [-8, 8]) {
		const from = { x: 38, y: 20 + side };
		const drive = track([
			{ ...run(0, 1000, 44, 38), from: { x: 44, y: 20 + 2 * side }, to: from, v1: 4.8 },
			{ ...run(1000, 1900, 38, 32), from, anim: "dribble", v1: 4.8 },
			{ ...run(1900, 2700, 32, 22), anim: "dribble", v0: 4.8, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const expected = structuredClone(drive.moves);
		expected[1]!.v0 = 4.8;
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), 1);
		assert.deepEqual(drive.moves, expected);
		const stride = drive.moves[1]!;
		const shape = runShape(10, 0.9, stride.v0, stride.v1);
		assert.strictEqual(shape.v0, 4.8);
		assert.isAtMost(shape.vc, runShape(10, 0.9, 0, 4.8).vc);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a marked first dribble carries back through an unmarked running catch", () => {
	for (const mode of ["carry", "plant", "steady", "noCatch", "reverse"]) {
		const approach = run(0, 1000, mode === "reverse" ? 32 : 44, 38);
		if (mode === "plant") {
			approach.v1 = 0;
		} else if (mode === "steady") {
			approach.steady = true;
		}
		const drive = track([
			approach,
			{ ...run(1000, 1300, 38, 32), anim: "dribble", v0: 4.8, v1: 5.7 },
			{ ...run(1300, 2600, 32, 22), anim: "dribble", v0: 5.7, v1: 4.8 },
		], mode === "noCatch" ? [] : [act(800, 1000, "catch")]);
		const tracks = new Map([[1, drive]]);
		const before = structuredClone(drive.moves);
		throughDrives(tracks);
		if (mode !== "carry") {
			assert.deepEqual(drive.moves, before);
			continue;
		}
		const [, first, last] = drive.moves;
		assert.strictEqual(runShape(6, 1, 0, approach.v1).v1, 4.8);
		assert.strictEqual(approach.t1, 1000);
		assert.strictEqual(first!.t0, approach.t1);
		assert.strictEqual(first!.t1, last!.t0);
		assert.strictEqual(last!.t1, 2600);
		const stride = runShape(6, (first!.t1 - first!.t0) / 1000, first!.v0, first!.v1);
		assert.strictEqual(stride.v0, approach.v1);
		assert.isAtMost(stride.vc, 18);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("only a continuous running catch supplies missing drive speed", () => {
	for (const mode of ["carry", "plant", "reverse", "gap", "noCatch"]) {
		const approach = { ...run(0, 1000, mode === "reverse" ? 26 : 38, 32), v1: 4.8 };
		const attack: Move = {
			...run(mode === "gap" ? 1100 : 1000, 1300, 32, 26),
			anim: "dribble", v1: 5.7, v0: mode === "plant" ? 0 : undefined,
		};
		const drive = track([
			approach, attack,
			{ ...run(1300, 2600, 26, 22), anim: "dribble", v0: 5.7, v1: 4.8 },
		], mode === "noCatch" ? [] : [act(800, 1000, "catch")]);
		const tracks = new Map([[1, drive]]);
		throughDrives(tracks);
		assert.strictEqual(attack.v0 ?? 0, mode === "carry" ? 4.8 : 0);
		if (mode === "carry") {
			assert.strictEqual(attack.t0, approach.t1);
			assert.strictEqual(attack.t1, drive.moves[2]!.t0);
			assert.strictEqual(drive.moves[2]!.t1, 2600);
			assert.isAtMost(runShape(6, (attack.t1 - attack.t0) / 1000, attack.v0, attack.v1).vc, 18);
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("an explicit dribble plant prevents a pre-catch launch on a long outlet", () => {
	const drive = track([
		stand(0, 1000, 48),
		{ ...run(1000, 3400, 48, 22), anim: "dribble", v0: 0, v1: 4.8 },
	], [act(800, 1000, "catch")]);
	const before = structuredClone(drive.moves);
	assert.strictEqual(carryThrough(drive, 1000, undefined, true), false);
	assert.deepEqual(drive.moves, before);
});

test("a catch into a reversing drive brakes before the first dribble", () => {
	for (const [delay, entry] of [
		[0, undefined], [250, undefined], [0, 5.6], [250, 5.6],
	] as const) {
		for (const x of [26, 38]) {
			const approach = run(0, 1000, x, 32);
			const attack: Move = {
				...run(1000 + delay, 2400, 32, 22), anim: "dribble", v0: entry, v1: 4.8,
			};
			const drive = track([
				approach, ...(delay ? [stand(1000, 1000 + delay, 32)] : []), attack,
			], [act(800, 1000, "catch")]);
			const changed = carryThrough(drive, 1000, undefined, true);
			if (entry) {
				assert.isTrue(changed);
			}
			const before = drive.moves[drive.moves.indexOf(attack) - 1]!;
			assert.strictEqual(before.t1, attack.t0);
			assert.deepEqual(before.to, attack.from);
			if (x === 26) {
				assert.strictEqual(before.v1 ?? 0, 0);
				assert.strictEqual(attack.v0 ?? 0, 0);
				if (delay) {
					assert.isAbove(before.v0!, 0);
				}
			} else {
				assert.isAbove(attack.v0!, 0);
				assert.strictEqual(before.v1, attack.v0);
			}
			assert.strictEqual(attack.t1, 2400);
			assert.strictEqual(attack.v1, 4.8);
		}
	}
});

test("running catches fill an unset drive entry but honor an explicit plant", () => {
	for (const delay of [0, 250]) {
		for (const entry of [undefined, 0]) {
			const approach = { ...run(0, 1000, 38, 32), v1: 5.6 };
			const attack: Move = {
				...run(1000 + delay, 2400, 32, 22), anim: "dribble", v0: entry, v1: 4.8,
			};
			const drive = track([
				approach, ...(delay ? [stand(1000, 1000 + delay, 32)] : []), attack,
			], [act(800, 1000, "catch")]);
			assert.isTrue(carryThrough(drive, 1000, undefined, true));
			if (entry === undefined) {
				assert.strictEqual(approach.t1, attack.t0);
				assert.strictEqual(attack.v0, approach.v1);
				assert.isTrue(approach.v1 > 0 && approach.v1 <= 5.6);
				assert.strictEqual(drive.moves.length, 2);
			} else {
				assert.strictEqual(attack.v0, 0);
				assert.strictEqual(approach.v1, 0);
				assert.strictEqual(approach.t1, 1000);
			}
			assert.strictEqual(attack.t1, 2400);
			assert.strictEqual(attack.v1, 4.8);
		}
	}
});

test("a planted arrival cannot launch a preset drive at full speed", () => {
	const approach = { ...run(0, 1000, 38, 32), v1: 0 };
	const attack: Move = {
		...run(1000, 2400, 32, 22), anim: "dribble", v0: 5.6, v1: 4.8,
	};
	const drive = track([approach, attack], [act(800, 1000, "catch")]);
	assert.isTrue(carryThrough(drive, 1000, undefined, true));
	assert.strictEqual(attack.v0, 0);
	assert.strictEqual(attack.v1, 4.8);
	assert.isFalse(carryThrough(drive, 1000, undefined, true));
});

test("equal catch speeds still respect the drive turn limit on either side", () => {
	for (const side of [-1, 1]) {
		const approach = {
			...run(0, 1000, 38, 32), from: { x: 36, y: 20 + side * 5 }, v1: 5.6,
		};
		const attack: Move = {
			...run(1000, 2400, 32, 22), anim: "dribble", v0: 5.6, v1: 4.8,
		};
		const drive = track([approach, attack], [act(800, 1000, "catch")]);
		assert.isTrue(carryThrough(drive, 1000, undefined, true));
		const change = approach.v1 * Math.sqrt(2 - 8 / Math.hypot(4, 5));
		assert.isTrue(change <= 4 + 1e-9);
		assert.isTrue(approach.v1 > 0);
		assert.strictEqual(attack.v0, approach.v1);
		assert.strictEqual(attack.v1, 4.8);
		assert.isFalse(carryThrough(drive, 1000, undefined, true));
	}
});

test("immediate catch and drive share the slower feasible boundary speed", () => {
	for (const [arrival, entry] of [[5.6, 4.8], [4.8, 5.6]] as const) {
		const approach = { ...run(0, 1000, 38, 32), v1: arrival };
		const attack: Move = {
			...run(1000, 2400, 32, 22), anim: "dribble", v0: entry, v1: 4.8,
		};
		const drive = track([approach, attack], [act(800, 1000, "catch")]);
		assert.isTrue(carryThrough(drive, 1000, undefined, true));
		assert.strictEqual(approach.v1, 4.8);
		assert.strictEqual(attack.v0, approach.v1);
		assert.strictEqual(approach.t1, 1000);
		assert.strictEqual(attack.t0, 1000);
		assert.strictEqual(attack.t1, 2400);
		assert.strictEqual(attack.v1, 4.8);
		assert.isFalse(carryThrough(drive, 1000, undefined, true));
	}
});

test("delayed preset drives keep moving across straight and angled catches", () => {
	for (const y of [20, 23]) {
		const approach = { ...run(0, 1000, 38, 32), from: { x: 38, y }, v1: 5.6 };
		const attack: Move = {
			...run(1250, 2400, 32, 22), anim: "dribble", v0: 5.6, v1: 4.8,
		};
		const drive = track([approach, stand(1000, 1250, 32), attack], [
			act(800, 1000, "catch"),
		]);
		assert.isTrue(carryThrough(drive, 1000, undefined, true));
		assert.strictEqual(drive.moves.length, 2);
		assert.strictEqual(approach.t1, attack.t0);
		assert.strictEqual(approach.v1, attack.v0);
		assert.isTrue(approach.v1 > 0 && approach.v1 <= 5.6);
		assert.strictEqual(attack.t1, 2400);
		assert.strictEqual(attack.v1, 4.8);
		assert.isFalse(carryThrough(drive, 1000, undefined, true));
	}
});

test("matching preset speeds cannot carry a running catch through a reversal", () => {
	for (const delay of [0, 250]) {
		for (const entry of [undefined, 0, 5.6]) {
			const approach = { ...run(0, 1000, 26, 32), v1: 5.6 };
			const attack: Move = {
				...run(1000 + delay, 2400, 32, 22), anim: "dribble", v0: entry, v1: 4.8,
			};
			const drive = track([
				approach, ...(delay ? [stand(1000, 1000 + delay, 32)] : []), attack,
			], [act(800, 1000, "catch")]);
			assert.isTrue(carryThrough(drive, 1000, undefined, true));
			const plant = drive.moves[drive.moves.indexOf(attack) - 1]!;
			assert.strictEqual(plant.v1 ?? 0, 0);
			assert.strictEqual(attack.v0 ?? 0, 0);
			assert.strictEqual(plant.t1, attack.t0);
			assert.strictEqual(attack.t1, 2400);
			assert.strictEqual(attack.v1, 4.8);
			assert.strictEqual(approach.v0 ?? 0, 0);
		}
	}
});

test("an infeasible reversal leaves both preset strides unchanged", () => {
	for (const shortApproach of [true, false]) {
		const drive = track([
			{ ...run(shortApproach ? 800 : 0, 1000, 26, 32), v1: 5.6 },
			{ ...run(1000, shortApproach ? 2400 : 1700, 32, 22), anim: "dribble", v0: 5.6, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const before = structuredClone(drive.moves);
		assert.strictEqual(carryThrough(drive, 1000, undefined, true), false);
		assert.deepEqual(drive.moves, before);
	}
});

test("a reversing catch leaves staged and over-budget restarts intact", () => {
	for (const steady of [true, false]) {
		const attack: Move = {
			...run(1000, steady ? 2400 : 1700, 32, 22),
			anim: "dribble", steady, v0: 5.6, v1: 4.8,
		};
		const drive = track([run(0, 1000, 26, 32), attack], [act(800, 1000, "catch")]);
		const before = structuredClone(drive.moves);
		assert.strictEqual(carryThrough(drive, 1000, undefined, true), false);
		assert.deepEqual(drive.moves, before);
	}
});

test("catch planning preserves a marked plant before a dribble drive", () => {
	for (const mark of ["incoming", "outgoing", "neither"]) {
		const approach = { ...run(0, 1000, 38, 32), v1: mark === "incoming" ? 0 : undefined };
		const attack: Move = {
			...run(1000, 2400, 32, 22), anim: "dribble",
			v0: mark === "outgoing" ? 0 : undefined, v1: 4.8,
		};
		const drive = track([approach, attack], [act(800, 1000, "catch")]);
		const changed = carryThrough(drive, 1000, undefined, true);
		if (mark === "neither") {
			assert.isTrue(changed);
			assert.isAbove(attack.v0!, 0);
			assert.strictEqual(approach.v1, attack.v0);
		} else {
			assert.strictEqual(changed, false);
			assert.strictEqual(approach.v1 ?? 0, 0);
			assert.strictEqual(attack.v0 ?? 0, 0);
		}
		throughDrives(new Map([[1, drive]]));
		assert.strictEqual(approach.t1, 1000);
		assert.strictEqual(attack.t1, 2400);
		assert.strictEqual(attack.v1, 4.8);
	}
});

test("a planted catch can launch a hard drive while a running catch keeps its timing", () => {
	for (const arrival of [0, 5.7, undefined]) {
		const approach = run(0, 1000, 36, 32);
		if (arrival !== undefined) {
			approach.v1 = arrival;
		}
		const drive = track([
			approach,
			{ ...run(1000, 3400, 32, 22), anim: "dribble", v1: 5.7 },
		], [act(800, 1000, "catch")]);
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), arrival === undefined ? 0 : 1);
		const attack = drive.moves[1]!;
		assert.strictEqual(attack.v0 ?? 0, arrival ?? 0);
		assert.strictEqual(approach.t1, 1000);
		assert.strictEqual(attack.t1, 3400);
		assert.closeTo(
			attack.t1 - attack.t0,
			arrival === 0 ? runMs(10, 18, 0, 1, 5.7) : 2400,
			1e-6,
		);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("drive timing preserves a staged acceleration into pickup", () => {
	for (const preceding of [false, true]) {
		const start = preceding ? 2000 : 0;
		const ramp: Move = {
			...run(start, start + 12000 / 5.7, 32, 26),
			anim: "dribble",
			steady: true,
			v0: 0,
			v1: 5.7,
		};
		const before = structuredClone(ramp);
		const drive = track(preceding
			? [{ ...run(0, start, 38, 32), anim: "dribble" }, ramp]
			: [ramp]);
		assert.strictEqual(throughDrives(new Map([[1, drive]])), preceding ? 1 : 0);
		assert.deepEqual(ramp, before);
	}
});

test("matching a moving setup still allows braking across a rushed cut", () => {
	const create = (entry?: number, distance = 6) => track([
		{ ...run(0, 1000, 38 + distance, 38), anim: "dribble", steady: true, v0: 4.8, v1: 5.7 },
		{ ...run(1000, 1300, 38, 32), anim: "dribble", v0: entry, v1: 5.7 },
		{ ...run(1300, 2600, 32, 22), to: { x: 22, y: 24 }, anim: "dribble", v0: 5.7, v1: 4.8 },
	]);
	const inherited = create();
	assert.strictEqual(throughDrives(new Map([[1, inherited]])), 1);
	const marked = create(5.7);
	const tracks = new Map([[1, marked]]);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(marked.moves, inherited.moves);
	assert.strictEqual(marked.moves[1]!.t0, 1000);
	assert.strictEqual(marked.moves[2]!.t1, 2600);
	for (const move of marked.moves.slice(1)) {
		const shape = runShape(Math.hypot(move.from.x - move.to.x, move.from.y - move.to.y), (move.t1 - move.t0) / 1000, move.v0, move.v1);
		assert.isAtMost(shape.vc, 18);
	}
	assert.strictEqual(throughDrives(tracks), 0);

	// A stretched setup can already match in playback despite different marks.
	const stretched = create(undefined, 4);
	assert.strictEqual(throughDrives(new Map([[1, stretched]])), 1);
	const playback = stretched.moves[1]!.v0!;
	assert.isBelow(playback, 5.7);
	const distinct = create(4.8, 4);
	assert.strictEqual(throughDrives(new Map([[1, distinct]])), 0);
	const matched = create(playback, 4);
	assert.strictEqual(throughDrives(new Map([[1, matched]])), 1);
	assert.deepEqual(matched.moves, stretched.moves);

	const blocked = create(5.7);
	const before = structuredClone(blocked.moves);
	const x = spotAt(marked, 1300).x;
	const help = track([{
		...run(700, 1900, x, x), anim: "shuffle",
		from: { x, y: 14 }, to: { x, y: 26 },
	}]);
	help.pid = 2;
	help.team = 1;
	assert.strictEqual(throughDrives(new Map([[1, blocked], [2, help]])), 0);
	assert.deepEqual(blocked.moves, before);
});

test("a moving setup carries its playback pace into a clear drive only", () => {
	for (const distance of [4, 6]) {
		const setup: Move = {
			...run(0, 1000, 38 + distance, 38), anim: "dribble", steady: true, v0: 4.8, v1: 5.7,
		};
		const handler = track([setup, { ...run(1000, 2400, 38, 22), anim: "dribble", v1: 4.8 }]);
		const original = structuredClone(handler);
		const tracks = new Map([[1, handler]]);
		throughDrives(tracks);
		const incoming = (spotAt(handler, 999.9).x - spotAt(handler, 1000).x) * 10000;
		const outgoing = (spotAt(handler, 1000).x - spotAt(handler, 1000.1).x) * 10000;
		assert.closeTo(outgoing, incoming, 0.01);
		assert.deepEqual(setup, original.moves[0]);
		assert.strictEqual(handler.moves[1]!.t0, 1000);
		assert.strictEqual(handler.moves[1]!.t1, 2400);
		assert.strictEqual(handler.moves[1]!.v1, 4.8);
		assert.strictEqual(throughDrives(tracks), 0);

		const planted = structuredClone(original);
		planted.moves[1]!.v0 = 0;
		const before = structuredClone(planted.moves);
		assert.strictEqual(throughDrives(new Map([[1, planted]])), 0);
		assert.deepEqual(planted.moves, before);

		const x = spotAt(handler, 1700).x;
		const defender = track([{
			...run(1100, 2300, x, x), anim: "shuffle",
			from: { x, y: 14 }, to: { x, y: 26 },
		}]);
		defender.pid = 2;
		defender.team = 1;
		const blocked = structuredClone(original);
		assert.strictEqual(throughDrives(new Map([[1, blocked], [2, defender]])), 0);
		assert.deepEqual(blocked.moves, original.moves);
	}
});

test("early help pins the launch but leaves room to brake into a fixed pickup", () => {
	const create = () => track([
		{ ...run(0, 4600, 48, 22), anim: "dribble" },
		{ ...run(4600, 5600, 22, 16), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const help = track([{
		...run(300, 1500, 48, 48), anim: "shuffle",
		from: { x: 48, y: 14 }, to: { x: 48, y: 26 },
	}]);
	help.pid = 2;
	help.team = 1;
	const handler = create();
	const tracks = new Map([[1, handler], [2, help]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const expected = create();
	expected.moves[0]!.v1 = 5.7;
	assert.deepEqual(handler.moves, expected.moves);
	assert.strictEqual(throughDrives(tracks), 0);
	const incoming = (spotAt(handler, 4599.9).x - spotAt(handler, 4600).x) * 10000;
	assert.closeTo(incoming, 5.7, 0.01);

	// Veto the fallback too if help crosses the original stride.
	const rotation = structuredClone(help);
	rotation.pid = 3;
	rotation.moves[0]!.from.x = rotation.moves[0]!.to.x = spotAt(handler, 900).x;
	tracks.set(3, rotation);
	const blocked = create();
	tracks.set(1, blocked);
	assert.strictEqual(throughDrives(tracks), 0);
	assert.deepEqual(blocked.moves, create().moves);
});

test("help on either stride keeps a clear moving cut connected to the pull-up", () => {
	const create = () => track([
		{ ...run(0, 2300, 48, 35), from: { x: 48, y: 22 }, anim: "dribble", v1: 5.7 },
		{ ...run(2300, 4600, 35, 22), anim: "dribble", v0: 5.7 },
		{ ...run(4600, 4800, 22, 20.95), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const crossing = (pid: number, x: number, t: number) => {
		const defender = track([{
			...run(t - 600, t + 600, x, x), anim: "shuffle",
			from: { x, y: 14 }, to: { x, y: 26 },
		}]);
		defender.pid = pid;
		defender.team = 1;
		return defender;
	};
	const handler = create();
	const tracks = new Map([[1, handler], [2, crossing(2, 48, 900)]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const expected = create();
	expected.moves[1]!.v1 = 5.7;
	assert.deepEqual(handler.moves, expected.moves);
	assert.strictEqual(throughDrives(tracks), 0);
	const incoming = (spotAt(handler, 4599.9).x - spotAt(handler, 4600).x) * 10000;
	assert.closeTo(incoming, 5.7, 0.01);
	// A cut pace can be supplied by either stride. Keep the original
	// clock and check both paths before filling any missing speeds.
	// The same cut must work when the pickup already matches.
	for (const marked of [false, true]) {
		for (const side of ["arrival", "departure", "both"] as const) {
			const partial = marked ? structuredClone(expected) : create();
			if (side === "arrival") {
				delete partial.moves[1]!.v0;
			} else if (side === "departure") {
				delete partial.moves[0]!.v1;
			}
			const before = structuredClone(partial);
			tracks.set(1, partial);
			assert.strictEqual(throughDrives(tracks), marked && side === "both" ? 0 : 1);
			assert.deepEqual(partial.moves, expected.moves);
			const cut = spotAt(partial, 2300);
			for (const t of [2299.9, 2300.1]) {
				const point = spotAt(partial, t);
				assert.closeTo(Math.hypot(point.x - cut.x, point.y - cut.y) * 10000, 5.7, 0.01);
			}
			assert.strictEqual(throughDrives(tracks), 0);
			for (const t of [900, 3400]) {
				const blocked = structuredClone(before);
				tracks.set(1, blocked);
				tracks.set(3, crossing(3, spotAt(expected, t).x, t));
				assert.strictEqual(throughDrives(tracks), 0);
				assert.deepEqual(blocked.moves, before.moves);
				tracks.delete(3);
			}
		}
	}

	// A rotation across the accelerated second stride sends the whole
	// connected drive back to its original clock, including the first cut.
	const fast = create();
	assert.strictEqual(throughDrives(new Map([[1, fast]])), 1);
	const stride = fast.moves[1]!;
	const rotation = (stride.t0 + stride.t1) / 2;
	tracks.set(2, crossing(2, spotAt(fast, rotation).x, rotation));
	for (const missing of ["arrival", "departure"] as const) {
		const drive = create();
		if (missing === "arrival") {
			delete drive.moves[0]!.v1;
		} else {
			delete drive.moves[1]!.v0;
		}
		const before = structuredClone(drive.moves);
		tracks.set(1, drive);
		tracks.set(3, crossing(3, spotAt(expected, 1500).x, 1500));
		assert.strictEqual(throughDrives(tracks), 0);
		assert.deepEqual(drive.moves, before);
		tracks.delete(3);
		assert.strictEqual(throughDrives(tracks), 1);
		assert.deepEqual(drive.moves, expected.moves);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("build speed through a cut before help arrives, then brake into pickup", () => {
	const create = () => track([
		{ ...run(0, 3500, 58, 32), anim: "dribble", v1: 16 },
		{ ...run(3500, 5200, 32, 22), anim: "dribble", v0: 16, v1: 4.8 },
	]);
	const free = create();
	throughDrives(new Map([[1, free]]));
	const crossing = free.moves[0]!.t0 + 600;
	const x = spotAt(free, crossing).x;
	const help = track([{
		...run(crossing - 600, crossing + 600, x, x), anim: "shuffle",
		from: { x, y: 14 }, to: { x, y: 26 },
	}]);
	help.team = 1;
	help.pid = 2;
	const drive = create();
	const tracks = new Map([[1, drive], [2, help]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const first = drive.moves[0]!;
	assert.strictEqual(first.t1, free.moves[0]!.t1);
	assert.strictEqual(first.v1, 16);
	const duration = first.t1 - first.t0;
	assert.isAbove(duration, runMs(26, 16, 0, 1, 16));
	assert.isAbove(26000 / duration, 11);
	for (let t = crossing - 600; t <= crossing + 600; t++) {
		const a = spotAt(drive, t);
		const b = spotAt(help, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	assert.isBelow(first.t0, free.moves[0]!.t0);
	assert.deepEqual(drive.moves[1], free.moves[1]);
	assert.strictEqual(throughDrives(tracks), 0);

	// Receiving the ball at the last clear launch leaves no time to wait.
	const onCatch = create();
	onCatch.moves[0]!.t0 = first.t0;
	tracks.set(1, onCatch);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(onCatch.moves, drive.moves);
	assert.strictEqual(throughDrives(tracks), 0);

	// A second rotation requires braking immediately after the cut.
	const late = structuredClone(help);
	late.pid = 3;
	const t = first.t1 + 150;
	late.moves[0]!.t0 = t - 600;
	late.moves[0]!.t1 = t + 600;
	late.start.x = late.moves[0]!.from.x = late.moves[0]!.to.x = spotAt(drive, t).x;
	const split = create();
	tracks.set(1, split);
	tracks.set(3, late);
	assert.strictEqual(throughDrives(tracks), 1);
	const brake = split.moves[1]!;
	assert.isBelow(brake.t0, first.t1);
	assert.strictEqual(brake.t1, 5200);
	const shape = runShape(10, (brake.t1 - brake.t0) / 1000, brake.v0, brake.v1);
	assert.closeTo(paceAlong(shape, 0), 16, 1e-6);
	assert.closeTo(paceAlong(shape, shape.T), 4.8, 1e-6);
	for (let ms = 0; ms <= 5200; ms++) {
		const a = spotAt(split, ms);
		for (const guard of [help, late]) {
			const b = spotAt(guard, ms);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
		}
	}
	assert.strictEqual(throughDrives(tracks), 0);

	// With possession starting at the successful launch, there is no
	// time for a size-up. The same cut and pickup are still reachable.
	const immediate = create();
	immediate.moves[0]!.t0 = split.moves[0]!.t0;
	tracks.set(1, immediate);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(immediate.moves, split.moves);
	assert.strictEqual(throughDrives(tracks), 0);

	// A later catch can still reach the same cut by accelerating harder.
	const delayed = create();
	const catchAt = split.moves[0]!.t0 + 100;
	delayed.moves[0]!.t0 = catchAt;
	tracks.set(1, delayed);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.strictEqual(delayed.moves[0]!.t0, catchAt);
	assert.strictEqual(delayed.moves[0]!.t1, delayed.moves[1]!.t0);
	assert.deepEqual(delayed.moves[1], brake);
	for (let ms = 0; ms <= 5200; ms++) {
		const a = spotAt(delayed, ms);
		for (const guard of [help, late]) {
			const b = spotAt(guard, ms);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
		}
	}
	assert.strictEqual(throughDrives(tracks), 0);

	const blocked = create();
	blocked.moves[0]!.t0 = split.moves[0]!.t0 + 300;
	const before = structuredClone(blocked.moves);
	tracks.set(1, blocked);
	assert.strictEqual(throughDrives(tracks), 0);
	assert.deepEqual(blocked.moves, before);
});

for (const speed of [5.7, 16]) {
	test(`advance a ${speed} ft/s cut to beat rotating help without moving pickup`, () => {
		const create = () => track([
			{ ...run(0, 2100, 58, 48), from: { x: 58, y: 22 }, anim: "dribble", v1: speed },
			{ ...run(2100, 5200, 48, 22), anim: "dribble", v0: speed, v1: 4.8 },
		]);
		const free = create();
		throughDrives(new Map([[1, free]]));
		const crossing = free.moves[1]!.t0 + 400;
		const x = spotAt(free, crossing).x;
		const help = track([{
			...run(crossing - 600, crossing + 600, x, x), anim: "shuffle",
			from: { x, y: 14 }, to: { x, y: 26 },
		}]);
		help.team = 1;
		help.pid = 2;
		const drive = create();
		const tracks = new Map([[1, drive], [2, help]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const [first, last] = drive.moves;
		assert.isAbove(first!.t0, 150);
		assert.isBelow(last!.t0, free.moves[1]!.t0);
		assert.strictEqual(first!.t1, last!.t0);
		assert.strictEqual(last!.t1, 5200);
		assert.strictEqual(first!.v1, speed);
		assert.strictEqual(last!.v0, speed);
		assert.strictEqual(last!.v1, 4.8);
		if (speed > 11) {
			// A longer brake than a sprint at the entry speed allows.
			assert.isAbove(5200 - last!.t0, runMs(26, speed, speed, 1, 4.8));
			assert.isAbove(26000 / (5200 - last!.t0), 11);
		}
		assert.isAtLeast(runShape(26, (5200 - last!.t0) / 1000, last!.v0, last!.v1).vc, 11 - 1e-6);
		for (let t = crossing - 600; t <= crossing + 600; t++) {
			const a = spotAt(drive, t);
			const b = spotAt(help, t);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
		}
		assert.strictEqual(throughDrives(tracks), 0);

		// The earlier approach also needs a clear lane.
		const at = (first!.t0 + first!.t1) / 2;
		const trap = track([{
			...run(at - 600, at + 600, 58, 58), anim: "shuffle",
			from: { x: spotAt(drive, at).x, y: 15 }, to: { x: spotAt(drive, at).x, y: 27 },
		}]);
		trap.team = 1;
		trap.pid = 3;
		const blocked = create();
		tracks.set(1, blocked);
		tracks.set(3, trap);
		assert.strictEqual(throughDrives(tracks), 0);
		assert.deepEqual(blocked.moves, create().moves);
	});
}

test("drive through late help at the actual entry pace of a fixed pickup", () => {
	for (const duration of [1000, 1500]) {
		const ramp: Move = {
			...run(4600, 4600 + duration, 22, 16),
			anim: "dribble", steady: true, v0: 5.7, v1: 4.8,
		};
		const before = structuredClone(ramp);
		const handler = track([{ ...run(0, 4600, 48, 22), anim: "dribble" }, ramp]);
		const defender = track([{
			...run(1800, 3000, 48, 48),
			from: { x: 48, y: 14 }, to: { x: 48, y: 26 }, anim: "shuffle",
		}]);
		defender.pid = 2;
		defender.team = 1;
		const tracks = new Map([[1, handler], [2, defender]]);
		const marked = structuredClone(handler);
		marked.moves[0]!.v1 = ramp.v0;
		assert.strictEqual(throughDrives(tracks), 1);
		const incoming = (spotAt(handler, 4599.9).x - spotAt(handler, 4600).x) * 10000;
		const outgoing = (spotAt(handler, 4600).x - spotAt(handler, 4600.1).x) * 10000;
		assert.closeTo(incoming, outgoing, 0.01);
		const pressure = new Map([[1, marked], [2, defender]]);
		assert.strictEqual(throughDrives(pressure), 1);
		const arrival = (spotAt(marked, 4599.9).x - spotAt(marked, 4600).x) * 10000;
		assert.closeTo(arrival, outgoing, 0.01);
		assert.deepEqual(marked.moves, handler.moves);
		assert.strictEqual(throughDrives(pressure), 0);
		assert.deepEqual(ramp, before);
		for (let t = 1800; t <= 3000; t += 5) {
			const a = spotAt(handler, t);
			const b = spotAt(defender, t);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
		}
		for (const exit of [0, 4.8]) {
			const separate = track([
				{ ...run(0, 4600, 48, 22), anim: "dribble", v1: exit },
				structuredClone(before),
			]);
			throughDrives(new Map([[1, separate], [2, defender]]));
			assert.strictEqual(separate.moves[0]!.v1, exit);
			assert.deepEqual(separate.moves[1], before);
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("drive spacing follows the acceleration and braking used in playback", () => {
	for (const sign of [-1, 1]) {
		const drive = track([
			{ ...run(0, 1800, 38, 32), anim: "dribble" },
			{ ...run(1800, 3600, 32, 22), anim: "dribble", v1: 5.7 },
		]);
		if (sign < 0) {
			drive.team = 1;
			drive.start.x = 94 - drive.start.x;
			for (const m of drive.moves) {
				m.from.x = 94 - m.from.x;
				m.to.x = 94 - m.to.x;
			}
		}
		assert.strictEqual(throughDrives(new Map([[1, drive]])), 1);
		for (const m of drive.moves) {
			const duration = (m.t1 - m.t0) / 1000;
			const shape = runShape(Math.abs(m.to.x - m.from.x), duration, m.v0, m.v1);
			for (const u of [0.25, 0.5, 0.75]) {
				const at = spotAt(drive, m.t0 + u * (m.t1 - m.t0));
				assert.closeTo(at.x, m.from.x - sign * alongShape(shape, u * duration), 1e-6);
			}
		}
	}
});

test("a drive from rest tracks the live defender gap even without waypoint speeds", () => {
	const handler = track([{ ...run(0, 1500, 38, 22), anim: "dribble" }]);
	const defender = track([{ ...run(0, 1500, 33, 17), anim: "shuffle" }]);
	defender.team = 1;
	const path = runShape(16, 1.5);
	for (const t of [250, 750, 1250, 1430]) {
		const x = spotAt(handler, t).x;
		assert.closeTo(x, 38 - alongShape(path, t / 1000), 1e-6);
		assert.closeTo(x - spotAt(defender, t).x, 5, 1e-6);
	}
});

test("a delayed drive cannot leave the handler standing in a defender's path", () => {
	for (const x of [38, 42]) {
		const handler = track([{ ...run(0, 3600, 38, 22), anim: "dribble" }]);
		const defender = track([{
			...run(0, 2400, x, x),
			from: { x, y: 14 }, to: { x, y: 26 }, anim: "shuffle",
		}]);
		defender.team = 1;
		defender.pid = 2;
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.isAbove(spotAt(defender, 1200).x - spotAt(handler, 1200).x, 1.5);
		const changes = throughDrives(tracks);
		assert.isAbove(spotAt(defender, 1200).x - spotAt(handler, 1200).x, 1.5);
		assert.strictEqual(changes, x === 38 ? 0 : 1);
		assert.strictEqual(handler.moves[0]!.t1, 3600);
	}
});

test("a defender crossing a planted restart vetoes the entire drive retiming", () => {
	const handler = track([
		{ ...run(0, 1800, 38, 32), anim: "dribble", v1: 0 },
		{ ...run(1800, 5400, 32, 22), anim: "dribble", v0: 0 },
	]);
	const defender = track([{
		...run(1800, 4200, 32, 32),
		from: { x: 32, y: 14 }, to: { x: 32, y: 26 }, anim: "shuffle",
	}]);
	defender.pid = 2;
	defender.team = 1;
	const before = structuredClone(handler.moves);
	assert.strictEqual(throughDrives(new Map([[1, handler], [2, defender]])), 0);
	assert.deepEqual(handler.moves, before);
	assert.strictEqual(throughDrives(new Map([[1, handler]])), 1);
	assert.isAbove(handler.moves[1]!.t0, 3000);
});

test("drive bursts respect when a defender crosses the lane after launch", () => {
	const create = () => track([{ ...run(0, 3600, 38, 22), anim: "dribble" }]);
	const free = create();
	assert.strictEqual(throughDrives(new Map([[1, free]])), 1);
	const x = spotAt(free, 2600).x;
	for (const start of [0, 2000]) {
		const handler = create();
		const defender = track([{
			...run(start, start + 1200, x, x),
			from: { x, y: 14 }, to: { x, y: 26 }, anim: "shuffle",
		}]);
		defender.pid = 2;
		defender.team = 1;
		assert.isAbove(x - spotAt(handler, 2600).x, 1.5);
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.strictEqual(throughDrives(tracks), 1);
		if (start === 2000) {
			const ahead = spotAt(handler, 2600).x;
			assert.isAbove(x - ahead, 1.5);
			// A second defender covering the earlier burst vetoes both.
			const help = structuredClone(defender);
			help.pid = 3;
			help.start.x = ahead;
			help.moves[0]!.from.x = ahead;
			help.moves[0]!.to.x = ahead;
			const blocked = create();
			const before = structuredClone(blocked.moves);
			tracks.set(1, blocked);
			tracks.set(3, help);
			assert.strictEqual(throughDrives(tracks), 0);
			assert.deepEqual(blocked.moves, before);
		} else {
			assert.deepEqual(handler.moves, free.moves);
		}
	}
});

test("a running catch cannot carry the handler into a retreating defender", () => {
	for (const gap of [1.6, 4]) {
		const attack: Move = { ...run(1000, 3400, 32, 22), anim: "dribble", v1: 5.7 };
		const handler = track([
			{ ...run(0, 1000, 36, 32), v1: 5.7 }, attack,
		], [act(800, 1000, "catch")]);
		const defender = track([{
			...run(1000, 3400, 32 - gap, 22 - gap), anim: "shuffle", v1: 5.7,
		}]);
		defender.team = 1;
		defender.pid = 2;
		const before = structuredClone(handler.moves);
		const distance = () => spotAt(handler, 1400).x - spotAt(defender, 1400).x;
		assert.closeTo(distance(), gap, 1e-6);
		const changes = throughDrives(new Map([[1, handler], [2, defender]]));
		assert.isAbove(distance(), 1.5);
		if (gap === 1.6) {
			assert.deepEqual(handler.moves, before);
		}
		assert.strictEqual(changes, gap === 4 ? 1 : 0);
	}
});

test("leave before a late trap when a hard drive still fits the pickup clock", () => {
	const handler = track([{ ...run(0, 4600, 48, 22), anim: "dribble" }]);
	const defender = track([{
		...run(1700, 2900, 48, 48),
		from: { x: 48, y: 14 }, to: { x: 48, y: 26 }, anim: "shuffle",
	}]);
	defender.pid = 2;
	defender.team = 1;
	const tracks = new Map([[1, handler], [2, defender]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const drive = handler.moves[0]!;
	assert.isAbove(drive.t0, 0);
	assert.strictEqual(drive.t1, 4600);
	assert.isAtLeast(runShape(26, (4600 - drive.t0) / 1000).vc, 11);
	for (let t = 1700; t <= 2900; t += 5) {
		const a = spotAt(handler, t);
		const b = spotAt(defender, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	assert.strictEqual(throughDrives(tracks), 0);
});

for (const exit of [0, 4.8, 5.7]) {
	test(`launch before help crosses the first step with a ${exit} ft/s pickup`, () => {
		const create = () => track([{ ...run(0, 4600, 48, 22), anim: "dribble", v1: exit }]);
		const free = create();
		assert.strictEqual(throughDrives(new Map([[1, free]])), 1);
		const crossing = exit ? 3000 : 2800;
		const x = spotAt(free, crossing).x;
		assert.isAbove(48 - x, 1.5);
		const handler = create();
		const defender = track([{
			...run(crossing - 600, crossing + 600, x, x),
			from: { x, y: 14 }, to: { x, y: 26 }, anim: "shuffle",
		}]);
		defender.pid = 2;
		defender.team = 1;
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.strictEqual(throughDrives(tracks), 1);
		const move = handler.moves[0]!;
		assert.isBelow(move.t0, free.moves[0]!.t0);
		assert.strictEqual(move.t1, 4600);
		const shape = runShape(26, (4600 - move.t0) / 1000, move.v0, move.v1);
		assert.closeTo(shape.v1, exit, 1e-6);
		assert.isAtLeast(shape.vc, 11 - 1e-6);
		for (let t = crossing - 600; t <= crossing + 600; t += 5) {
			const a = spotAt(handler, t);
			const b = spotAt(defender, t);
			assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
		}
		assert.strictEqual(throughDrives(tracks), 0);
		// A second defender covers the early launch. Split the two
		// rotations while keeping the same pickup and fast-drive bin.
		const help = structuredClone(defender);
		help.pid = 3;
		help.start.x = help.moves[0]!.from.x = help.moves[0]!.to.x = spotAt(handler, crossing).x;
		const split = create();
		const pressure = new Map([[1, split], [2, defender], [3, help]]);
		assert.strictEqual(throughDrives(pressure), 1);
		const stride = split.moves[0]!;
		assert.isAbove(stride.t0, move.t0);
		assert.isBelow(stride.t0, free.moves[0]!.t0);
		assert.strictEqual(stride.t1, move.t1);
		const fitted = runShape(26, (stride.t1 - stride.t0) / 1000, stride.v0, stride.v1);
		assert.closeTo(fitted.v1, exit, 1e-6);
		assert.isAtLeast(fitted.vc, 11 - 1e-6);
		for (let t = crossing - 600; t <= crossing + 600; t++) {
			const a = spotAt(split, t);
			for (const guard of [defender, help]) {
				const b = spotAt(guard, t);
				assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
			}
		}
		assert.strictEqual(throughDrives(pressure), 0);
		if (exit === 5.7) {
			// Move the second rotation closer. The previous split still
			// clears both defenders, but the launch window is narrower.
			const inside = structuredClone(help);
			inside.start.x = inside.moves[0]!.from.x = inside.moves[0]!.to.x = help.start.x + 2.2;
			const narrow = create();
			narrow.moves[0]!.t0 = move.t0 + 50;
			const lane = new Map([[1, narrow], [2, defender], [3, inside]]);
			assert.strictEqual(throughDrives(lane), 1);
			const burst = narrow.moves[0]!;
			assert.strictEqual(burst.t1, move.t1);
			assert.strictEqual(burst.v1, exit);
			assert.isAtLeast(runShape(26, (burst.t1 - burst.t0) / 1000, 0, exit).vc, 11 - 1e-6);
			for (let t = crossing - 600; t <= crossing + 600; t++) {
				const a = spotAt(narrow, t);
				for (const guard of [defender, inside]) {
					const b = spotAt(guard, t);
					assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
				}
			}
			assert.strictEqual(throughDrives(lane), 0);
		}
		// With possession starting after the early launch, the same gap remains.
		const late = create();
		late.moves[0]!.t0 = move.t0 + 50;
		assert.isAbove(stride.t0 - late.moves[0]!.t0, 150);
		pressure.set(1, late);
		assert.strictEqual(throughDrives(pressure), 1);
		assert.deepEqual(late.moves, split.moves);
		assert.strictEqual(throughDrives(pressure), 0);
		// The same opening can fall between the last traffic probe and
		// the minimum delay. A later possession must still find it.
		for (const margin of [1, 10, 20]) {
			const tight = create();
			tight.moves[0]!.t0 = stride.t0 - 150 - margin;
			pressure.set(1, tight);
			assert.strictEqual(throughDrives(pressure), 1);
			assert.closeTo(tight.moves[0]!.t0, stride.t0, 1);
			assert.strictEqual(tight.moves[0]!.t1, stride.t1);
			assert.strictEqual(throughDrives(pressure), 0);
		}
		const blocked = create();
		blocked.moves[0]!.t0 = stride.t0 - 149;
		pressure.set(1, blocked);
		const before = structuredClone(blocked.moves);
		assert.strictEqual(throughDrives(pressure), 0);
		assert.deepEqual(blocked.moves, before);
	});
}

test("beat rotating help before a cut without retiming the turn or gather", () => {
	const create = () => track([
		{ ...run(0, 4600, 54, 28), anim: "dribble" },
		{ ...run(4600, 5800, 28, 22), to: { x: 22, y: 24 }, anim: "dribble", v0: 5.7, v1: 4.8 },
	]);
	const free = create();
	assert.strictEqual(throughDrives(new Map([[1, free]])), 1);
	const turn = free.moves[1]!;
	const crossing = free.moves[0]!.t0 + 600;
	const x = spotAt(free, crossing).x;
	assert.isAbove(54 - x, 1.5);
	const defender = track([{
		...run(crossing - 600, crossing + 600, x, x),
		from: { x, y: 14 }, to: { x, y: 26 }, anim: "shuffle",
	}]);
	defender.pid = 2;
	defender.team = 1;
	const handler = create();
	const tracks = new Map([[1, handler], [2, defender]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const first = handler.moves[0]!;
	assert.isBelow(first.t0, free.moves[0]!.t0);
	assert.strictEqual(first.t1, turn.t0);
	assert.strictEqual(first.v1, turn.v0);
	assert.strictEqual(turn.v0, 5.7);
	assert.strictEqual(turn.v1, 4.8);
	assert.strictEqual(turn.t1, 5800);
	assert.closeTo(runShape(26, (first.t1 - first.t0) / 1000, 0, first.v1).vc, 11, 1e-6);
	assert.deepEqual(handler.moves[1], turn);
	for (let t = crossing - 600; t <= crossing + 600; t += 5) {
		const a = spotAt(handler, t);
		const b = spotAt(defender, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	assert.strictEqual(throughDrives(tracks), 0);
});

test("a planted restart can beat a late trap without moving the plant or pickup", () => {
	const create = () => track([
		{ ...run(0, 1800, 54, 48), anim: "dribble", v1: 0 },
		{ ...run(1800, 6400, 48, 22), anim: "dribble", v0: 0 },
	]);
	const free = create();
	assert.strictEqual(throughDrives(new Map([[1, free]])), 1);
	const handler = create();
	const defender = track([{
		...run(3500, 4700, 48, 48),
		from: { x: 48, y: 14 }, to: { x: 48, y: 26 }, anim: "shuffle",
	}]);
	defender.pid = 2;
	defender.team = 1;
	const tracks = new Map([[1, handler], [2, defender]]);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(handler.moves[0], free.moves[0]);
	const restart = handler.moves[1]!;
	assert.strictEqual(restart.v0, 0);
	assert.isAbove(restart.t0, 1800);
	assert.isBelow(restart.t0, free.moves[1]!.t0);
	assert.strictEqual(restart.t1, 6400);
	assert.closeTo(runShape(26, (6400 - restart.t0) / 1000).vc, 11, 1e-6);
	for (let t = 3500; t <= 4700; t += 5) {
		const a = spotAt(handler, t);
		const b = spotAt(defender, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	assert.strictEqual(throughDrives(tracks), 0);
	// A staged setup keeps its own clock. Only a stationary join
	// allows the burst to react independently to the late trap.
	for (const style of [{ steady: true }, { face: -1 }] as const) {
		for (const [exit, entry] of [[0, undefined], [undefined, 0], [5.7, 5.7], [undefined, undefined]] as const) {
			const staged = create();
			const setup = staged.moves[0]!;
			const attack = staged.moves[1]!;
			Object.assign(setup, style, { v1: exit });
			attack.v0 = entry;
			const before = structuredClone(staged.moves);
			const pressure = new Map([[1, staged], [2, defender]]);
			const planted = exit === 0 || entry === 0;
			assert.strictEqual(throughDrives(pressure), planted ? 1 : 0);
			assert.deepEqual(setup, before[0]);
			if (planted) {
				assert.strictEqual(attack.t0, restart.t0);
				assert.strictEqual(attack.t1, restart.t1);
			} else {
				assert.deepEqual(attack, before[1]);
			}
			assert.strictEqual(throughDrives(pressure), 0);
		}
	}
	// A catch pins the setup only until the full stop. The same defense
	// must still trigger the same early restart after the catch ends.
	for (const end of [1800, 1900]) {
		const pinned = create();
		pinned.acts.push(act(1500, end, "catch"));
		const before = structuredClone(pinned.moves);
		const pressure = new Map([[1, pinned], [2, defender]]);
		assert.strictEqual(throughDrives(pressure), end === 1800 ? 1 : 0);
		assert.deepEqual(pinned.moves[0], before[0]);
		assert.deepEqual(pinned.moves[1], end === 1800 ? restart : before[1]);
		assert.strictEqual(throughDrives(pressure), 0);
	}
});

test("a moving catch fixes the approach clock only until the first explicit plant", () => {
	for (const mark of ["arrival", "departure"]) {
		const handler = track([
			{ ...run(0, 1000, 58, 54), v1: 5.6 },
			{ ...run(1000, 2800, 54, 48), anim: "dribble", v0: 5.6,
				v1: mark === "arrival" ? 0 : undefined },
			{ ...run(2800, 7400, 48, 22), anim: "dribble",
				v0: mark === "departure" ? 0 : undefined, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const approach = structuredClone(handler.moves.slice(0, 2));
		const defender = track([{
			...run(4700, 5900, 48, 48),
			from: { x: 48, y: 14 }, to: { x: 48, y: 26 }, anim: "shuffle",
		}]);
		defender.pid = 2;
		defender.team = 1;
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.strictEqual(throughDrives(tracks), 1);
		assert.deepEqual(handler.moves.slice(0, 2), approach);
		const restart = handler.moves[2]!;
		assert.isAbove(restart.t0, 2800);
		assert.strictEqual(restart.t1, 7400);
		const shape = runShape(26, (7400 - restart.t0) / 1000, restart.v0, restart.v1);
		assert.closeTo(shape.vc, 11, 1e-6);
		assert.strictEqual(shape.v1, 4.8);
		assert.isAbove(48 - spotAt(handler, 5300).x, 1.5);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a perimeter plant preserves one-sided running catch speed before the burst", () => {
	for (const incoming of [true, false]) {
		const approach = run(0, 1000, 64, 58);
		const first: Move = { ...run(1000, 2800, 58, 48), anim: "dribble", v1: 0 };
		if (incoming) {
			approach.v1 = 5.6;
		} else {
			first.v0 = 5.6;
		}
		const handler = track([
			approach, first,
			{ ...run(2800, 7400, 48, 22), anim: "dribble", v0: 0, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const tracks = new Map([[1, handler]]);
		throughDrives(tracks);
		assert.strictEqual(approach.v1, 5.6);
		assert.strictEqual(first.v0, 5.6);
		assert.strictEqual(first.t0, 1000);
		assert.strictEqual(first.t1, 2800);
		assert.strictEqual(first.v1, 0);
		assert.isAbove(handler.moves[2]!.t0, 2800);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a stretched running catch carries playback speed into the first dribble", () => {
	for (const [v0, plant] of [[undefined, 2800], [5.6, 3000], [5.6, 2800]] as const) {
		const approach = { ...run(0, 1000, 62, 58), steady: true, v0: 5.6, v1: 5.6 };
		const first: Move = { ...run(1000, plant, 58, 48), anim: "dribble", v0, v1: 0 };
		const handler = track([
			approach, first,
			{ ...run(plant, 7400, 48, 22), anim: "dribble", v0: 0, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const before = structuredClone(approach);
		const tracks = new Map([[1, handler]]);
		throughDrives(tracks);
		assert.deepEqual(approach, before);
		const incoming = (spotAt(handler, 999.9).x - spotAt(handler, 1000).x) * 10000;
		const outgoing = (spotAt(handler, 1000).x - spotAt(handler, 1000.1).x) * 10000;
		// On the tighter clock, lowering entry speed would force a faster peak.
		const duration = (plant - 1000) / 1000;
		if (runShape(10, duration, 4).vc > runShape(10, duration, v0).vc) {
			assert.strictEqual(first.v0, v0);
		} else {
			assert.closeTo(outgoing, incoming, 0.01);
		}
		assert.strictEqual(first.v1, 0);
		assert.isAbove(handler.moves[2]!.t0, plant);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("matching a perimeter catch cannot force a faster approach to the plant", () => {
	const first: Move = { ...run(1000, 2800, 54, 48), anim: "dribble", v1: 0 };
	const handler = track([
		{ ...run(0, 1000, 58, 54), v1: 5.6 }, first,
		{ ...run(2800, 7400, 48, 22), anim: "dribble", v0: 0 },
	], [act(800, 1000, "catch")]);
	assert.isBelow(runShape(6, 1.8).vc, 5.6);
	assert.strictEqual(throughDrives(new Map([[1, handler]])), 1);
	assert.strictEqual(first.v0, undefined);
	assert.isAbove(handler.moves[2]!.t0, 2800);
});

test("pressure on the incoming catch cannot cancel an independent planted restart", () => {
	for (const blocked of [false, true]) {
		const handler = track([
			run(0, 1000, 64, 58),
			{ ...run(1000, 2800, 58, 48), anim: "dribble", v0: 5.6, v1: 0 },
			{ ...run(2800, 7400, 48, 22), anim: "dribble", v0: 0, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const before = structuredClone(handler.moves);
		const trailer = track([run(0, 1000, 65.6, 59.6)]);
		trailer.pid = 2;
		trailer.team = 1;
		const tracks = new Map([[1, handler], [2, trailer]]);
		if (blocked) {
			const help = track([{
				...run(2800, 5200, 48, 48),
				from: { x: 48, y: 14 }, to: { x: 48, y: 26 }, anim: "shuffle",
			}]);
			assert.isAbove(48 - spotAt(handler, 4000).x, 1.5);
			help.pid = 3;
			help.team = 1;
			tracks.set(3, help);
		}
		assert.strictEqual(throughDrives(tracks), blocked ? 0 : 1);
		assert.deepEqual(handler.moves.slice(0, 2), before.slice(0, 2));
		const restart = handler.moves[2]!;
		if (blocked) {
			assert.deepEqual(restart, before[2]);
		} else {
			assert.isAbove(restart.t0, 2800);
			assert.strictEqual(restart.t1, 7400);
			assert.strictEqual(restart.v1, 4.8);
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a blocked size-up preserves the next attack only across a full stop", () => {
	for (const planted of [true, false]) {
		const first: Move = {
			...run(0, 3600, 38, 22), anim: "dribble", v1: planted ? 0 : undefined,
		};
		const next: Move = { ...run(3600, 6000, 22, 12), anim: "dribble", v1: 4.8 };
		const handler = track([first, next]);
		const before = structuredClone(handler.moves);
		const defender = track([{
			...run(0, 2400, 38, 38),
			from: { x: 38, y: 14 }, to: { x: 38, y: 26 }, anim: "shuffle",
		}]);
		defender.team = 1;
		defender.pid = 2;
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.strictEqual(throughDrives(tracks), planted ? 1 : 0);
		assert.deepEqual(first, before[0]);
		assert.isAbove(38 - spotAt(handler, 1200).x, 1.5);
		if (planted) {
			assert.isAbove(next.t0, 3600);
			assert.strictEqual(next.t1, 6000);
			const shape = runShape(10, (6000 - next.t0) / 1000, next.v0, next.v1);
			assert.isAtLeast(shape.vc, 11);
			assert.strictEqual(shape.v1, 4.8);
		} else {
			assert.deepEqual(next, before[1]);
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a planted setup keeps its pace and the downhill counter gets its own read", () => {
	for (const origin of [22, 28, 32]) {
		for (const covered of [false, true]) {
			const retreat: Move = { ...run(0, 2000, origin, 32), anim: "dribble", v1: 0 };
			if (origin === 32) {
				retreat.from = { x: 32, y: 14 };
			}
			const counter: Move = { ...run(2000, 4400, 32, 22), anim: "dribble", v1: 4.8 };
			const handler = track([retreat, counter]);
			const before = structuredClone(handler.moves);
			const tracks = new Map([[1, handler]]);
			if (covered) {
				const defender = track([{
					...run(2000, 3200, 32, 32),
					from: { x: 32, y: 14 }, to: { x: 32, y: 26 }, anim: "shuffle",
				}]);
				defender.pid = 2;
				defender.team = 1;
				tracks.set(2, defender);
			}
			assert.strictEqual(throughDrives(tracks), covered ? 0 : 1);
			assert.deepEqual(retreat, before[0]);
			if (covered) {
				assert.deepEqual(counter, before[1]);
			} else {
				assert.isAbove(counter.t0, 2000);
				assert.strictEqual(counter.t1, 4400);
				const shape = runShape(10, (4400 - counter.t0) / 1000, 0, counter.v1);
				assert.isAtLeast(shape.vc, 11);
				assert.strictEqual(shape.v1, 4.8);
			}
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("drive pace ends at the plant before a step-back or side-step", () => {
	for (const end of [{ x: 26, y: 20 }, { x: 22, y: 16 }, { x: 22, y: 24 }]) {
		const attack: Move = { ...run(0, 3000, 34, 22), anim: "dribble", v1: 0 };
		const escape: Move = {
			...run(3000, 4200, 22, end.x), to: end, anim: "dribble", v0: 0, v1: 4.8,
		};
		const original = track([structuredClone(escape)]);
		const handler = track([attack, escape]);
		const defender = track([{ ...run(0, 3000, 31, 19), anim: "shuffle" }]);
		defender.pid = 2;
		defender.team = 1;
		const tracks = new Map([[1, handler], [2, defender]]);
		assert.strictEqual(throughDrives(tracks), 1);
		assert.deepEqual(escape, original.moves[0]);
		assert.strictEqual(attack.t1, 3000);
		const shape = runShape(12, (3000 - attack.t0) / 1000, attack.v0, attack.v1);
		assert.isAtLeast(shape.vc, 11);
		assert.strictEqual(shape.v1, 0);
		const gap = (t: number) => {
			const a = spotAt(handler, t);
			const b = spotAt(defender, t);
			return Math.hypot(a.x - b.x, a.y - b.y);
		};
		assert.isAbove(gap(3550), gap(3000));
		for (let t = 3000; t <= 4200; t += 20) {
			assert.deepEqual(spotAt(handler, t), spotAt(original, t));
		}
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("a turn too sharp to carry keeps the same plant clock with or without speed marks", () => {
	for (const end of [{ x: 26, y: 20 }, { x: 22, y: 16 }, { x: 22, y: 24 }]) {
		const create = (stop?: number) => track([
			{ ...run(0, 3000, 34, 22), anim: "dribble", v1: stop },
			{ ...run(3000, 4200, 22, end.x), to: end, anim: "dribble", v0: stop, v1: 4.8 },
		]);
		const marked = create(0);
		const implicit = create();
		const defender = track([{ ...run(0, 3000, 31, 19), anim: "shuffle" }]);
		defender.pid = 2;
		defender.team = 1;
		for (const handler of [marked, implicit]) {
			const tracks = new Map([[1, handler], [2, defender]]);
			assert.strictEqual(throughDrives(tracks), 1);
			assert.strictEqual(handler.moves[0]!.t1, 3000);
			assert.strictEqual(handler.moves[1]!.t0, 3000);
			assert.strictEqual(throughDrives(tracks), 0);
		}
		for (let t = 0; t <= 4200; t += 20) {
			assert.deepEqual(spotAt(implicit, t), spotAt(marked, t));
		}
	}
});

test("an unmarked retreat into a downhill reversal keeps the setup on both ends", () => {
	for (const team of [0, 1] as const) {
		const x = (at: number) => team === 0 ? at : 94 - at;
		for (const covered of [false, true]) {
			const setup: Move = { ...run(0, 2000, x(22), x(32)), anim: "dribble" };
			const attack: Move = { ...run(2000, 4400, x(32), x(22)), anim: "dribble", v1: 4.8 };
			const handler = track([setup, attack]);
			handler.team = team;
			const before = structuredClone(handler.moves);
			const lane = x(covered ? 32 : 36);
			const defender = track([{
				...run(2000, 3200, lane, lane),
				from: { x: lane, y: 14 }, to: { x: lane, y: 26 }, anim: "shuffle",
			}]);
			defender.team = team === 0 ? 1 : 0;
			defender.pid = 2;
			const tracks = new Map([[1, handler], [2, defender]]);
			const eased = structuredClone(handler);
			eased.moves[0]!.steady = true;
			const facing = structuredClone(handler);
			facing.moves[0]!.face = team === 0 ? -1 : 1;
			assert.strictEqual(throughDrives(tracks), covered ? 0 : 1);
			assert.deepEqual(setup, before[0]);
			if (covered) {
				assert.deepEqual(attack, before[1]);
			} else {
				const shape = runShape(10, (4400 - attack.t0) / 1000, attack.v0, attack.v1);
				assert.isAtLeast(shape.vc, 11);
				assert.strictEqual(shape.v1, 4.8);
				assert.strictEqual(attack.t1, 4400);
			}
			// An unpaced reception fixes the retreat timing, but the
			// subsequent reversal has the same lane and pickup clock.
			const receiver = track([
				run(0, 600, x(26), x(22)),
				{ ...setup, t0: 600 },
				structuredClone(before[1]!),
			], [act(400, 600, "catch")]);
			receiver.team = team;
			const approach = structuredClone(receiver.moves.slice(0, 2));
			const defense = new Map([[1, receiver], [2, defender]]);
			assert.strictEqual(throughDrives(defense), covered ? 0 : 1);
			assert.deepEqual(receiver.moves.slice(0, 2), approach);
			assert.deepEqual(receiver.moves[2], attack);
			assert.strictEqual(throughDrives(defense), 0);
			const continuous = structuredClone(receiver);
			continuous.moves[2] = structuredClone(before[1]!);
			continuous.moves[1]!.v1 = continuous.moves[2]!.v0 = 5.7;
			const unchanged = structuredClone(continuous.moves);
			assert.strictEqual(throughDrives(new Map([[1, continuous], [2, defender]])), 0);
			assert.deepEqual(continuous.moves, unchanged);
			for (const staged of [eased, facing]) {
				const original = structuredClone(staged.moves[0]);
				const pressure = new Map([[1, staged], [2, defender]]);
				assert.strictEqual(throughDrives(pressure), covered ? 0 : 1);
				assert.deepEqual(staged.moves[0], original);
				assert.deepEqual(staged.moves[1], attack);
				assert.strictEqual(throughDrives(pressure), 0);
				// A marked moving join must never become a size-up.
				const moving = structuredClone(staged);
				moving.moves[1] = structuredClone(before[1]!);
				moving.moves[0]!.v1 = moving.moves[1]!.v0 = 5.7;
				const untouched = structuredClone(moving.moves);
				assert.strictEqual(throughDrives(new Map([[1, moving], [2, defender]])), 0);
				assert.deepEqual(moving.moves, untouched);
			}
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});

test("help blocking a retimed cut still permits a continuous catch on the original clock", () => {
	for (const side of [-8, 8]) {
		const from = { x: 38, y: 20 + side };
		const drive = track([
			{ ...run(0, 1000, 44, 38), from: { x: 44, y: 20 + 2 * side }, to: from, v1: 4.8 },
			{ ...run(1000, 1900, 38, 32), from, anim: "dribble", v1: 4.8 },
			{ ...run(1900, 2600, 32, 22), anim: "dribble", v0: 4.8, v1: 4.8 },
		], [act(800, 1000, "catch")]);
		const expected = structuredClone(drive.moves);
		expected[1]!.v0 = 4.8;
		const free = structuredClone(drive);
		throughDrives(new Map([[1, free]]));
		const help = track([{
			...run(1450, 2650, 28, 28), anim: "shuffle",
			from: { x: 28, y: 14 }, to: { x: 28, y: 26 },
		}]);
		help.team = 1;
		help.pid = 2;
		const clearance = (player: Track) => {
			let gap = Infinity;
			for (let t = 1000; t <= 2600; t++) {
				const a = spotAt(player, t);
				const b = spotAt(help, t);
				gap = Math.min(gap, Math.hypot(a.x - b.x, a.y - b.y));
			}
			return gap;
		};
		assert.isBelow(clearance(free), 1.5);
		const tracks = new Map([[1, drive], [2, help]]);
		assert.strictEqual(throughDrives(tracks), 1);
		assert.deepEqual(drive.moves, expected);
		assert.isAbove(clearance(drive), 1.5);
		assert.strictEqual(throughDrives(tracks), 0);
	}
});

test("running drive keeps pickup speed when help blocks the faster cut", () => {
	const drive = track([
		{ ...run(1000, 1900, 42, 32), anim: "dribble", v0: 4.8, v1: 4.8 },
		{ ...run(1900, 2600, 32, 22), anim: "dribble", v0: 4.8 },
		{ ...run(2600, 3600, 22, 16), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const blocked = structuredClone(drive);
	const expected = structuredClone(drive.moves);
	expected[1]!.v1 = 5.7;
	const free = structuredClone(drive);
	throughDrives(new Map([[1, free]]));
	const help = track([{
		...run(1450, 2650, 28, 28), anim: "shuffle",
		from: { x: 28, y: 14 }, to: { x: 28, y: 26 },
	}]);
	help.team = 1;
	help.pid = 2;
	const gap = (player: Track) => {
		let closest = Infinity;
		for (let t = 1000; t <= 2600; t++) {
			const a = spotAt(player, t);
			const b = spotAt(help, t);
			closest = Math.min(closest, Math.hypot(a.x - b.x, a.y - b.y));
		}
		return closest;
	};
	assert.isBelow(gap(free), 1.5);
	const tracks = new Map([[1, drive], [2, help]]);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.isAbove(gap(drive), 1.5);
	const incoming = (spotAt(drive, 2599.9).x - spotAt(drive, 2600).x) * 10000;
	const outgoing = (spotAt(drive, 2600).x - spotAt(drive, 2600.1).x) * 10000;
	assert.closeTo(incoming, outgoing, 0.01);
	assert.deepEqual(drive.moves, expected);
	assert.strictEqual(throughDrives(tracks), 0);

	// A later rotation covers both routes.
	help.moves[0]!.t0 += 60;
	help.moves[0]!.t1 += 60;
	assert.isBelow(gap(free), 1.5);
	assert.isBelow(gap(drive), 1.5);
	tracks.set(1, blocked);
	assert.strictEqual(throughDrives(tracks), 0);
	assert.strictEqual(blocked.moves[1]!.v1, undefined);
});

test("a peak speed veto preserves the original cut into a clear pickup", () => {
	const drive = track([
		{ ...run(0, 800, 42, 32), anim: "dribble", v0: 4.8, v1: 4.8 },
		{ ...run(800, 1800, 32, 22), anim: "dribble", v0: 4.8 },
		{ ...run(1800, 2800, 22, 16), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const blocked = structuredClone(drive);
	const expected = structuredClone(drive.moves);
	expected[1]!.v1 = 5.7;
	const tracks = new Map([[1, drive]]);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(drive.moves, expected);
	const incoming = (spotAt(drive, 1799.9).x - spotAt(drive, 1800).x) * 10000;
	const outgoing = (spotAt(drive, 1800).x - spotAt(drive, 1800.1).x) * 10000;
	assert.closeTo(incoming, outgoing, 0.01);
	assert.strictEqual(throughDrives(tracks), 0);

	const x = spotAt(drive, 1300).x;
	const help = track([{
		...run(700, 1900, x, x), anim: "shuffle",
		from: { x, y: 14 }, to: { x, y: 26 },
	}]);
	help.team = 1;
	help.pid = 2;
	const before = structuredClone(blocked.moves);
	assert.strictEqual(throughDrives(new Map([[1, blocked], [2, help]])), 0);
	assert.deepEqual(blocked.moves, before);
});

test("a preset pickup cannot bypass the peak speed check on a drive from rest", () => {
	for (const exit of [undefined, 5.7]) {
		const drive = track([
			{ ...run(0, 1000, 42, 32), anim: "dribble", v0: 0, v1: 4.8 },
			{ ...run(1000, 2200, 32, 22), anim: "dribble", v0: 4.8, v1: exit },
			{ ...run(2200, 3200, 22, 16), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
		]);
		const expected = structuredClone(drive.moves);
		expected[1]!.v1 = 5.7;
		const tracks = new Map([[1, drive]]);
		assert.strictEqual(throughDrives(tracks), exit === undefined ? 1 : 0);
		assert.deepEqual(drive.moves, expected);
		assert.strictEqual(throughDrives(tracks), 0);
		assert.deepEqual(drive.moves, expected);
	}
});

test("early help preserves momentum through an unmarked angled cut into pickup", () => {
	const drive = track([
		{ ...run(0, 1500, 38, 32), from: { x: 38, y: 28 }, anim: "dribble" },
		{ ...run(1500, 3000, 32, 22), anim: "dribble" },
		{ ...run(3000, 3200, 22, 20.95), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const help = track([{
		...run(250, 1450, 38, 38), anim: "shuffle",
		from: { x: 38, y: 22 }, to: { x: 38, y: 34 },
	}]);
	help.team = 1;
	help.pid = 2;
	const blocked = structuredClone(drive);
	const tracks = new Map([[1, drive], [2, help]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const [first, last] = drive.moves;
	assert.strictEqual(first!.t0, 0);
	assert.strictEqual(first!.t1, 1500);
	assert.strictEqual(last!.t0, 1500);
	assert.strictEqual(last!.t1, 3000);
	assert.isAbove(first!.v1!, 0);
	assert.strictEqual(first!.v1, last!.v0);
	assert.strictEqual(last!.v1, 5.7);
	for (let t = 250; t <= 1450; t++) {
		const a = spotAt(drive, t);
		const b = spotAt(help, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	assert.strictEqual(throughDrives(tracks), 0);

	help.moves[0]!.t0 = 0;
	help.moves[0]!.t1 = 1200;
	tracks.set(1, blocked);
	const before = structuredClone(blocked.moves);
	assert.strictEqual(throughDrives(tracks), 0);
	assert.deepEqual(blocked.moves, before);
});

test("straight pickup fallback respects both original stride peaks", () => {
	const drive = track([
		{ ...run(0, 1500, 42, 32), anim: "dribble" },
		{ ...run(1500, 3000, 32, 22), anim: "dribble" },
		{ ...run(3000, 3200, 22, 20.95), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
	]);
	const help = track([{
		...run(250, 1450, 42, 42), anim: "shuffle",
		from: { x: 42, y: 14 }, to: { x: 42, y: 26 },
	}]);
	help.team = 1;
	help.pid = 2;
	const blocked = structuredClone(drive);
	const preset = structuredClone(drive);
	preset.moves[1]!.v1 = 5.7;
	const tracks = new Map([[1, drive], [2, help]]);
	assert.strictEqual(throughDrives(tracks), 1);
	const [first, last] = drive.moves;
	assert.strictEqual(first!.t0, 0);
	assert.strictEqual(first!.t1, 1500);
	assert.strictEqual(first!.v1, last!.v0);
	assert.isAbove(first!.v1!, 0);
	assert.isAtMost(first!.v1!, runShape(10, 1.5).vc);
	assert.strictEqual(last!.v1, 5.7);
	assert.strictEqual(throughDrives(tracks), 0);

	for (let t = 250; t <= 1450; t++) {
		const a = spotAt(drive, t);
		const b = spotAt(help, t);
		assert.isAtLeast(Math.hypot(a.x - b.x, a.y - b.y), 1.5);
	}
	tracks.set(1, preset);
	assert.strictEqual(throughDrives(tracks), 1);
	assert.deepEqual(preset.moves, drive.moves);
	assert.isAtMost(first!.v1!, runShape(10, 1.5, 0, 5.7).vc);
	assert.strictEqual(throughDrives(tracks), 0);
	const x = spotAt(drive, 2200).x;
	const rotation = track([{
		...run(1600, 2800, x, x), anim: "shuffle",
		from: { x, y: 14 }, to: { x, y: 26 },
	}]);
	rotation.team = 1;
	rotation.pid = 3;
	tracks.set(1, blocked);
	tracks.set(3, rotation);
	const before = structuredClone(blocked.moves);
	assert.strictEqual(throughDrives(tracks), 0);
	assert.deepEqual(blocked.moves, before);
});

test("a defended drive reads adjacent cut speeds from either stride", () => {
	const help = track([{
		...run(250, 1450, 52, 52), anim: "shuffle",
		from: { x: 52, y: 14 }, to: { x: 52, y: 26 },
	}]);
	help.team = 1;
	help.pid = 2;
	for (const cut of [0, 1]) {
		const drive = track([
			{ ...run(0, 1300, 52, 42), anim: "dribble" },
			{ ...run(1300, 2900, 42, 32), anim: "dribble" },
			{ ...run(2900, 4400, 32, 22), anim: "dribble" },
			{ ...run(4400, 4600, 22, 20.95), anim: "dribble", steady: true, v0: 5.7, v1: 4.8 },
		]);
		drive.moves[cut]!.v1 = 5.7;
		drive.moves[cut + 1]!.v0 = 5.7;
		const expected = structuredClone(drive);
		assert.strictEqual(throughDrives(new Map([[1, expected], [2, help]])), 1);
		assert.isAbove(expected.moves[1 - cut]!.v1!, 0);
		for (const arrival of [true, false]) {
			const partial = structuredClone(drive);
			if (arrival) {
				delete partial.moves[cut + 1]!.v0;
			} else {
				delete partial.moves[cut]!.v1;
			}
			const tracks = new Map([[1, partial], [2, help]]);
			assert.strictEqual(throughDrives(tracks), 1);
			assert.deepEqual(partial.moves, expected.moves);
			assert.strictEqual(throughDrives(tracks), 0);
		}
	}
});
