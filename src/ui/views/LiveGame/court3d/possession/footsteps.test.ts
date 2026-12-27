import { assert, describe, test } from "vitest";
import type { Pt } from "../geometry.ts";
import {
	type FootStep,
	footPlanner,
	footsteps,
	type StepIn,
} from "./footsteps.ts";
import { stepsPerSecond } from "./gait.ts";

// A path from how he goes each moment: (t ms) => [vx, vy] (feet a second),
// stepped a millisecond at a time from `start`.
const pathOf = (
	start: Pt,
	until: number,
	vel: (t: number) => [number, number],
): ((t: number) => Pt) => {
	const xs = new Float64Array(until + 1);
	const ys = new Float64Array(until + 1);
	let x = start.x;
	let y = start.y;
	for (let t = 0; t <= until; t++) {
		xs[t] = x;
		ys[t] = y;
		const [vx, vy] = vel(t);
		x += vx / 1000;
		y += vy / 1000;
	}
	return (t) => {
		const i = Math.max(0, Math.min(until, Math.round(t)));
		return { x: xs[i]!, y: ys[i]! };
	};
};

const clamp01 = (x: number) => Math.min(1, Math.max(0, x));
const INCHES = 78;
const inOf = (
	at: (t: number) => Pt,
	to: number,
	yaw: (t: number) => number,
	stance = false,
): StepIn => ({
	from: 0,
	to,
	at,
	yaw,
	stance: () => stance,
	cadence: (mode, v) =>
		stepsPerSecond(
			mode === "walk" ? "walk" : mode === "back" ? "backpedal" : "run",
			v,
			INCHES,
		),
	height: INCHES / 12,
});
const run = (
	at: (t: number) => Pt,
	to: number,
	yaw: (t: number) => number,
	stance = false,
): FootStep[] => footsteps(inOf(at, to, yaw, stance));

// (Where the foot is against him partway through its time down: a running
// foot is under him under a third of the way through - see UNDER_RUN.)
const RUN_UNDER = 0.3;
const along = (s: FootStep, at: (t: number) => Pt, dir: Pt, share = 0.5) => {
	const c = at(s.t0 + (Math.min(s.t1, s.t0 + 2000) - s.t0) * share);
	return (s.x - c.x) * dir.x + (s.y - c.y) * dir.y;
};

describe("3D possession sim: where his feet come down", () => {
	test("running straight: one foot then the other, on his beat, under him", () => {
		const at = pathOf({ x: 0, y: 25 }, 4000, () => [15, 0]);
		const steps = run(at, 4000, () => 0);
		const going = steps.filter((s) => s.t0 > 1000 && s.t1 < 3500);
		assert.isAtLeast(going.length, 4);
		const rate = stepsPerSecond("run", 15, INCHES);
		for (let i = 1; i < going.length; i++) {
			const a = going[i - 1]!;
			const b = going[i]!;
			assert.notEqual(a.foot, b.foot);
			assert.closeTo(b.t0 - a.t0, 1000 / rate, 30);
			assert.closeTo(b.x - a.x, 15 / rate, 0.5);
			// (Under him a third of the way through its time down - out to its
			// own side.)
			assert.closeTo(along(b, at, { x: 1, y: 0 }, RUN_UNDER), 0, 0.3);
			const side = b.y - at((b.t0 + b.t1) / 2).y;
			// (Going +x, his left is -y: see bodyPoint in evaluate.ts.)
			assert.isTrue(b.foot === 0 ? side > 0 : side < 0, "on its own side");
		}
		// (Each down a third of a stride or less: off the floor between.)
		for (const s of going) {
			assert.isBelow(s.t1 - s.t0, (2 * 1000) / rate / 2);
		}
	});

	// (How far apart across his way his feet land one after the other, his own
	// side out, and how long each takes.)
	const landed = (
		pace: number,
		off = 0,
		more: Partial<StepIn> = {},
	): { out: number[]; long: number[]; took: number[] } => {
		const at = pathOf({ x: 5, y: 25 }, 6000, () => [pace, 0]);
		const steps = footsteps({ ...inOf(at, 6000, () => off), ...more }).filter(
			(s) => s.t0 > 1000 && s.t0 < 5000,
		);
		const of = (what: (a: FootStep, b: FootStep) => number) =>
			steps.slice(1).map((b, i) => what(steps[i]!, b));
		return {
			out: of((a, b) => (b.y - a.y) * (b.foot === 0 ? 1 : -1)),
			long: of((a, b) => b.x - a.x),
			took: of((a, b) => b.t0 - a.t0),
		};
	};
	const mean = (l: number[]) => l.reduce((a, b) => a + b, 0) / l.length;

	test("the faster he runs, the nearer one line his feet land", () => {
		const jog = mean(landed(8).out);
		const run = mean(landed(14).out);
		assert.isAbove(jog, 0.25);
		assert.isBelow(jog, 0.6);
		assert.isAbove(run, 0);
		assert.isBelow(run, 0.3);
	});

	test("no two steps alike: some a little longer, some over the line", () => {
		const odd = {
			uneven: (t: number) => 1 + 0.15 * Math.sin(t / 97),
			strays: (t: number) => 1.6 * Math.sin(Math.round(t / 100) ** 2),
		};
		const plain = landed(14);
		const own = landed(14, 0, odd);
		const range = (l: number[]) => Math.max(...l) - Math.min(...l);
		assert.isBelow(range(plain.took), 12);
		assert.isAbove(range(own.took), 20);
		assert.isBelow(range(own.took), 90);
		// (Over the line now and then, by inches: both steps far in, 8 at most.)
		assert.isBelow(Math.min(...own.out), 0);
		assert.isAbove(Math.min(...own.out), -0.7);
		// (And on the middle as near it as ever.)
		assert.closeTo(mean(own.out), mean(plain.out), 0.2);
	});

	test("quick with his chest turned well off his way he runs it, slow he slides", () => {
		for (const off of [-1.2, 1.2]) {
			// (Sliding, a long step out and a short one closing in behind it;
			// running, one as long as the next.)
			const apart = (pace: number) => {
				const { long } = landed(pace, off);
				return Math.max(...long) - Math.min(...long);
			};
			assert.isBelow(apart(9), 0.8, `turned ${off}`);
			assert.isAbove(apart(5), 1.5, `turned ${off}`);
		}
	});

	test("no limp: walked with his body turned off his way, one step as long as the next", () => {
		for (const off of [-0.65, 0.65]) {
			const { long } = landed(4, off);
			const half = (r: number) => mean(long.filter((_, i) => i % 2 === r));
			assert.isBelow(Math.abs(half(0) - half(1)), 0.6, `turned ${off}`);
		}
	});

	test("already running as it starts: in stride from the first moment", () => {
		const at = pathOf({ x: 0, y: 25 }, 3000, () => [15, 0]);
		const steps = run(at, 3000, () => 0);
		const rate = stepsPerSecond("run", 15, INCHES);
		// (A foot down as it starts, under him - not both set and skating.)
		const down = steps.filter((s) => s.t0 <= 0 && s.t1 > 0);
		assert.equal(down.length, 1);
		assert.closeTo(along(down[0]!, at, { x: 1, y: 0 }, RUN_UNDER), 0, 0.3);
		// (The next one on his beat.)
		const first = steps.find((s) => s.t0 > 0)!;
		assert.notEqual(first.foot, down[0]!.foot);
		assert.closeTo(first.t0 - down[0]!.t0, 1000 / rate, 30);
		assert.closeTo(along(first, at, { x: 1, y: 0 }, RUN_UNDER), 0, 0.3);
	});

	test("a tiny cadence change keeps the braking foot in place across a grid boundary", () => {
		// At 13 ft/s, start braking at 20 ft/s² after 100 ms.
		const at = (t: number) => ({
			x: (13 * t) / 1000 - 10 * (Math.max(0, t - 100) / 1000) ** 2,
			y: 0,
		});
		// (As much of a stride down as a run at 13 ft/s has: see DUTY_RUN.)
		const duty = 0.28 - (0.03 * 3) / 3.5;
		const plant = (down: number) =>
			footsteps({
				...inOf(at, 1000, () => 0),
				cadence: () => (2000 * duty) / down,
			}).find((s) => s.foot === 0)!;
		const a = plant(199.99);
		const b = plant(200.01);
		assert.isBelow(a.t1 - a.t0, 200);
		assert.isAbove(b.t1 - b.t0, 200);
		assert.closeTo(a.x, b.x, 0.001);
	});

	test("pulling up: braking steps out in front, then set, feet side by side", () => {
		// 16 ft/s, braking at 18 ft/s2 from 1.5 s, then stood.
		const v = (t: number) => Math.max(0, 16 - Math.max(0, t - 1500) * 0.018);
		const at = pathOf({ x: 0, y: 25 }, 4000, (t) => [v(t), 0]);
		const steps = run(at, 4000, () => 0);
		const stopAt = 1500 + 16 / 0.018;
		// (The last of them set beside the one before.)
		const braking = steps
			.filter((s) => s.t0 >= 1500 && s.t0 <= stopAt + 300)
			.slice(0, -1);
		assert.isAtLeast(braking.length, 2);
		assert.isAtMost(braking.length, 4);
		// (Out in front of him as each comes down - well in front, but no
		// further than he reaches.)
		for (const s of braking) {
			const c = at(s.t0);
			assert.isAbove(s.x - c.x, 0.6);
			assert.isBelow(Math.hypot(s.x - c.x, s.y - c.y), 2.4);
		}
		// Set: both down from soon after he stops, side by side under him.
		const end = at(4000);
		const lastR = steps.findLast((s) => s.foot === 0)!;
		const lastL = steps.findLast((s) => s.foot === 1)!;
		assert.equal(lastR.t1, Infinity);
		assert.equal(lastL.t1, Infinity);
		assert.isBelow(Math.max(lastR.t0, lastL.t0), stopAt + 700);
		assert.closeTo((lastR.x + lastL.x) / 2, end.x, 0.6);
		// (On a wide base, wider than he stands waiting.)
		assert.isAbove(Math.abs(lastR.y - lastL.y), 1.8);
	});

	test("getting going hard: over his feet, not strung out ahead of them", () => {
		// Off at 14 ft/s2 from a walk.
		const v = (t: number) => Math.min(16, 3 + Math.max(0, t - 500) * 0.014);
		const at = pathOf({ x: 0, y: 25 }, 2500, (t) => [v(t), 0]);
		const steps = run(at, 2500, () => 0).filter(
			(s) => s.t0 > 550 && s.t0 < 1350,
		);
		assert.isAtLeast(steps.length, 2);
		for (const s of steps) {
			// (Down a little out in front of him, as at an even pace.)
			assert.isAbove(s.x - at(s.t0).x, 0.4);
		}
	});

	test("a short burst and stop: a foot left behind steps up, not mirrored out in front", () => {
		// Stood, then 6 ft/s for 0.4 s, then stood again.
		const at = pathOf({ x: 20, y: 25 }, 3000, (t) =>
			t > 1000 && t < 1400 ? [6, 0] : [0, 0],
		);
		const steps = run(at, 3000, () => 0);
		const end = at(3000);
		const R = steps.findLast((s) => s.foot === 0)!;
		const L = steps.findLast((s) => s.foot === 1)!;
		// (Set under him, a short stagger - not one 1.5 ft out in front of
		// him and the other as far behind.)
		assert.isBelow(Math.abs(R.x - L.x), 1.3);
		assert.closeTo((R.x + L.x) / 2, end.x, 0.5);
		for (const s of steps) {
			if (s.t0 > 1000) {
				assert.isBelow(Math.abs(s.x - at(s.t0).x), 1.3, `at ${s.t0}`);
			}
		}
	});

	test("cutting hard: the plant goes down wide, outside the turn", () => {
		// 13 ft/s east, then round to the north over a third of a second -
		// from any moment of his stride.
		const outs: number[] = [];
		for (let from = 1300; from < 2000; from += 50) {
			const turn = (t: number) => (clamp01((t - from) / 350) * Math.PI) / 2;
			const at = pathOf({ x: 0, y: 25 }, 3000, (t) => [
				13 * Math.cos(turn(t)),
				13 * Math.sin(turn(t)),
			]);
			const steps = run(at, 3000, turn);
			// The one down through the middle of the turn - or, there in the
			// air between steps, the one coming down nearest it.
			const mid = from + 175;
			const plant =
				steps.find((s) => s.t0 <= mid && s.t1 >= mid) ??
				steps
					.filter((s) => s.t0 >= from && s.t0 <= from + 350)
					.sort((a, b) => Math.abs(a.t0 - mid) - Math.abs(b.t0 - mid))[0]!;
			assert.isDefined(plant);
			// (Outside the turn: away from where it turns to - south-east of
			// him.)
			const c = at((plant.t0 + plant.t1) / 2);
			outs.push((plant.x - c.x - (plant.y - c.y)) * Math.SQRT1_2);
		}
		// (The outside foot, wide - and the inside one, when it is that one's
		// turn, under him: never out to the inside.)
		assert.isAtLeast(outs.filter((x) => x > 0.6).length, outs.length / 2);
		assert.isAbove(Math.min(...outs), -0.3);
	});

	test("sliding: out and close, his feet never crossing", () => {
		// Facing up the floor (+y), sliding along it (+x) at 7 ft/s and back.
		const at = pathOf({ x: 40, y: 25 }, 4000, (t) => [t < 2000 ? 7 : -7, 0]);
		const steps = run(at, 4000, () => Math.PI / 2, true);
		// (Whenever both are on the floor: quick, the one that leads is up off
		// it and on its way out again as the other closes.)
		let both = 0;
		for (let t = 200; t <= 4000; t += 5) {
			const R = steps.find((s) => s.foot === 0 && s.t0 <= t && s.t1 >= t);
			const L = steps.find((s) => s.foot === 1 && s.t0 <= t && s.t1 >= t);
			if (!R || !L) {
				continue;
			}
			both++;
			// (Facing +y, his left is +x: see bodyPoint in evaluate.ts.)
			assert.isAbove(L.x - R.x, 0.4, `at ${t}`);
		}
		// (Not much of it: at this pace men slide in hops, both feet up as often as
		// both down. Turned back all at once, he sets the one foot out and is off
		// it.)
		assert.isAbove(both, 5);
	});

	test("sliding: his lead foot out, the other closing only as he is past it", () => {
		// Facing up the floor (+y), sliding along it (+x): his left foot leads.
		// As NBA men on film do (142 slides): some 3 steps a second, however
		// quick he goes, the closing foot down .6 to .7 of a stride after the
		// lead one.
		for (const v of [4, 6, 8]) {
			const at = pathOf({ x: 10, y: 25 }, 6000, () => [v, 0]);
			const steps = run(at, 6000, () => Math.PI / 2, true).filter(
				(s) => s.t0 > 1500 && s.t0 < 5500,
			);
			const rate =
				((steps.length - 1) * 1000) / (steps.at(-1)!.t0 - steps[0]!.t0);
			assert.closeTo(rate, 3.1, 0.25, `${v} ft/s`);
			const lead = steps.filter((s) => s.foot === 1);
			for (let i = 0; i < lead.length - 1; i++) {
				const close = steps.find((s) => s.foot === 0 && s.t0 > lead[i]!.t0)!;
				assert.closeTo(
					(close.t0 - lead[i]!.t0) / (lead[i + 1]!.t0 - lead[i]!.t0),
					0.65,
					0.06,
					`${v} ft/s`,
				);
			}
		}
	});

	test("planned a little at a time as the game plays: the same steps", () => {
		const at = pathOf({ x: 10, y: 10 }, 8000, (t) => [
			(t % 3000 < 1500 ? 14 : 3) * Math.cos(t / 800),
			(t % 3000 < 1500 ? 14 : 3) * Math.sin(t / 1100),
		]);
		const yaw = (t: number) => t / 1300;
		const all = footsteps(inOf(at, 8000, yaw));
		const plan = footPlanner(inOf(at, 8000, yaw));
		for (let t = 0; t <= 8000; t += 16) {
			plan.through(t);
		}
		plan.through(8000);
		assert.deepEqual(plan.steps, all);
	});

	test("stood in a stance of his move's own: steps into it, one foot at a time", () => {
		// Stood facing +x; from 0.5 s on, a wide stance (a screen, say): his
		// right foot out to +y, his left to -y (see bodyPoint in evaluate.ts).
		const at = pathOf({ x: 40, y: 25 }, 3000, () => [0, 0]);
		const own = (t: number): [Pt, Pt] | undefined =>
			t < 500
				? undefined
				: [
						{ x: 40.2, y: 26.05 },
						{ x: 39.8, y: 23.95 },
					];
		const steps = footsteps({ ...inOf(at, 3000, () => 0), own });
		for (const foot of [0, 1] as const) {
			const s = steps.findLast((s) => s.foot === foot)!;
			const want = own(3000)![foot];
			assert.isBelow(s.t0, 1400);
			assert.isBelow(Math.hypot(s.x - want.x, s.y - want.y), 0.35);
		}
		// (Never both up at once.)
		for (let t = 0; t <= 3000; t += 10) {
			const down = steps.filter((s) => s.t0 <= t && t <= s.t1);
			assert.isAtLeast(down.length, 1, `at ${t}`);
		}
	});

	test("a jab step: the foot goes out where his move puts it, and back", () => {
		const at = pathOf({ x: 40, y: 25 }, 3000, () => [0, 0]);
		// His triple threat - his jab foot (his right) stabbed out 1.3 ft at
		// his man (+x) over 1000 to 1160 ms, held, and back by 1500.
		const R0 = { x: 40.1, y: 25.7 };
		const L0 = { x: 39.8, y: 24.3 };
		const out = (t: number) =>
			t < 1000
				? 0
				: t < 1160
					? (t - 1000) / 160
					: t < 1300
						? 1
						: t < 1500
							? 1 - (t - 1300) / 200
							: 0;
		const own = (t: number): [Pt, Pt] => [
			{ x: R0.x + 1.3 * out(t), y: R0.y },
			L0,
		];
		const steps = footsteps({ ...inOf(at, 3000, () => 0), own });
		const R = steps.filter((s) => s.foot === 0);
		const jab = R.find((s) => s.t0 > 900 && s.t0 < 1400)!;
		assert.isDefined(jab);
		assert.closeTo(jab.x, R0.x + 1.3, 0.35);
		const back = R.find((s) => s.t0 > jab.t0)!;
		assert.isDefined(back);
		assert.isBelow(back.t0, 1900);
		assert.closeTo(back.x, R0.x, 0.35);
		// (His left stays put through it.)
		const L = steps.filter((s) => s.foot === 1 && s.t0 <= 2000 && s.t1 >= 900);
		assert.equal(L.length, 1);
	});

	test("landing from a jump under way: down on both feet, then on in stride", () => {
		const at = pathOf({ x: 10, y: 25 }, 2000, () => [12, 0]);
		const steps = footsteps({ ...inOf(at, 2000, () => 0), set: true });
		const first = steps.filter((s) => s.t0 === 0);
		assert.equal(first.length, 2);
		// (Then stepping on with him.)
		const after = steps.filter((s) => s.t0 > 0 && s.t0 < 1500);
		assert.isAtLeast(after.length, 3);
	});

	test("running into a take-off: no foot left down out behind him as he goes up", () => {
		const at = pathOf({ x: 0, y: 25 }, 4000, () => [15, 0]);
		// (Up off the floor at every point of his stride.)
		for (let to = 1500; to < 1900; to += 20) {
			// (Up off the floor - a layup, a block - or not: into a move with
			// legs of its own.)
			const off = to % 40 === 0;
			const steps = footsteps({ ...inOf(at, to, () => 0), off });
			const c = at(to);
			for (const foot of [0, 1] as const) {
				const mine = steps.filter((s) => s.foot === foot);
				const i = mine.findLastIndex((s) => s.t0 <= to);
				const s = mine[i]!;
				if (s.t1 >= to) {
					// Down as he goes up: under him, as a foot down holds him.
					assert.isAtMost(
						Math.hypot(s.x - c.x, s.y - c.y),
						2.4 * (INCHES / 78) + 0.3,
						`${foot} at ${to}`,
					);
				} else {
					// Up: swung on through with him, toward a spot out ahead.
					const n = mine[i + 1];
					assert.isDefined(n, `${foot} at ${to}: up, going nowhere`);
					assert.isAbove(n!.t0, s.t1);
					assert.isAbove(n!.x, c.x - 0.5);
					// (Taking off, its knee driven on through: halfway through its
					// swing at the most as he leaves the floor.)
					if (off) {
						assert.isAtMost((to - s.t1) / (n!.t0 - s.t1), 0.5 + 1e-9);
					}
				}
			}
		}
	});

	test("running into a take-off: up off a foot, whatever his stride", () => {
		for (const v of [9, 13, 17, 21]) {
			// (Going up at every moment of a stride there is.)
			for (let to = 2400; to < 2900; to += 25) {
				const at = pathOf({ x: 0, y: 25 }, to, () => [v, 0]);
				const steps = footsteps({ ...inOf(at, to, () => 0), off: true });
				const what = `${v} ft/s, up at ${to}`;
				const on = steps.filter((s) => s.t0 < to && s.t1 >= to);
				assert.strictEqual(on.length, 1, what);
				// (Down out in front of him, and he is past it as he goes.)
				const down = to - on[0]!.t0;
				assert.isAtLeast(down, 80, what);
				assert.isAtMost(down, 400, what);
				assert.isAbove(on[0]!.x, at(on[0]!.t0).x, what);
				assert.isBelow(on[0]!.x, at(to).x, what);
				assert.isAtLeast(on[0]!.x, at(to).x - 3, what);
				// (No step before it hurried or hung on by much.)
				const lands = steps.map((s) => s.t0).filter((t) => t > 800 && t < to);
				for (const [i, t] of lands.slice(1).entries()) {
					assert.isAtLeast(t - lands[i]!, 200, what);
					assert.isAtMost(t - lands[i]!, 560, what);
				}
			}
		}
	});
	test("bursting off his feet, or lunging and pulling up: no foot held down out behind him", () => {
		// (Stood, then off as hard as he goes; and a lunge across, stopped.)
		const paths: [
			string,
			(t: number) => [number, number],
			(t: number) => number,
		][] = [
			[
				"burst",
				(t) => [t < 1000 ? 0 : Math.min(21, (t - 1000) * 0.3), 0],
				() => 0,
			],
			[
				"lunge",
				(t) => [
					0,
					t < 1000 || t > 1250
						? 0
						: 20 * Math.sin((Math.PI * (t - 1000)) / 250),
				],
				() => 0,
			],
		];
		for (const [name, vel, yaw] of paths) {
			const at = pathOf({ x: 10, y: 10 }, 3000, vel);
			const steps = run(at, 3000, yaw);
			for (const s of steps) {
				for (let t = Math.max(0, s.t0); t <= Math.min(3000, s.t1); t += 10) {
					const c = at(t);
					assert.isAtMost(
						Math.hypot(s.x - c.x, s.y - c.y),
						2.4 * (INCHES / 78) + 0.6,
						`${name}: foot ${s.foot} down from ${s.t0}, at ${t}`,
					);
				}
			}
		}
	});

	test("a foot is down at one spot at a time, and up a moment between", () => {
		const at = pathOf({ x: 10, y: 10 }, 6000, (t) => [
			8 * Math.cos(t / 700),
			8 * Math.sin(t / 900),
		]);
		const steps = run(at, 6000, (t) => t / 1500);
		for (const foot of [0, 1]) {
			const mine = steps.filter((s) => s.foot === foot);
			for (let i = 1; i < mine.length; i++) {
				assert.isAtLeast(mine[i]!.t0 - mine[i - 1]!.t1, 150);
			}
		}
	});

	test("walking round a sharp turn: no foot comes down turned in across the other, and only one well ahead of it comes down past it - by inches", () => {
		// Walking 4.5 ft/s, his going swung from one side of the way he faces
		// to the other (or he facing round with it, half as far) over a
		// moment - either way round, at the start of a stride or partway in.
		const toeOut = (8 * Math.PI) / 180;
		for (const sign of [1, -1]) {
			for (const over of [400, 600, 900]) {
				for (const turnsToo of [false, true]) {
					for (const start of [1000, 1130, 1260]) {
						const way = (t: number) =>
							sign *
							(-0.95 + 1.85 * Math.min(1, Math.max(0, (t - start) / over)));
						const face = (t: number) => (turnsToo ? way(t) / 2 : 0);
						const at = pathOf({ x: 40, y: 25 }, 3000, (t) => [
							4.5 * Math.cos(way(t)),
							4.5 * Math.sin(way(t)),
						]);
						const steps = run(at, 3000, face);
						const what = `sign ${sign} over ${over} turns ${turnsToo} start ${start}`;
						for (const s of steps) {
							if (s.t0 < 300 || s.t0 > 2800) {
								continue;
							}
							const o = steps.findLast(
								(x) => x.foot !== s.foot && x.t0 < s.t0 && x.t1 >= s.t0,
							);
							if (!o) {
								continue;
							}
							// (Its toes round toward the other's side of him: his right is
							// a yaw turned on.)
							const side = s.foot === 0 ? -1 : 1;
							const d = s.yaw - o.yaw;
							const turnedIn =
								Math.atan2(Math.sin(d), Math.cos(d)) * side * (180 / Math.PI);
							assert.isAtMost(turnedIn, 20.5, `${what} at ${s.t0}`);
							// (Out to its own side of the other, under hips turned halfway
							// between the ways the two go.)
							const a = s.yaw - (s.foot === 0 ? toeOut : -toeOut);
							const b = o.yaw - (o.foot === 0 ? toeOut : -toeOut);
							const mid = Math.atan2(
								Math.sin(a) + Math.sin(b),
								Math.cos(a) + Math.cos(b),
							);
							const right = { x: -Math.sin(mid), y: Math.cos(mid) };
							const out =
								((s.x - o.x) * right.x + (s.y - o.y) * right.y) *
								(s.foot === 0 ? 1 : -1);
							// (Walked on over it, as men do a step in thirty: ahead of it,
							// never beside it.)
							const on =
								(s.x - o.x) * Math.cos(mid) + (s.y - o.y) * Math.sin(mid);
							assert.isAtLeast(
								out,
								on > 1 ? -0.4 : 0.05,
								`${what} at ${s.t0}, ${on} ahead`,
							);
						}
					}
				}
			}
		}
	});

	// The ball in his hands: stood with it, he turns round and leans off a
	// step - on his pivot foot, the other stepping round it, not both feet
	// stepped round under him (a travel).
	test("the ball in his hands, stood: his pivot foot stays put, the other steps round it", () => {
		const ease = (t: number, a: number, b: number) =>
			Math.min(1, Math.max(0, (t - a) / (b - a)));
		const at = pathOf({ x: 60, y: 25 }, 4000, (t) =>
			t > 1500 && t < 2500 ? [0, 1.2] : [0, 0],
		);
		const yaw = (t: number) => 2.4 * ease(t, 1000, 2000);
		const held: [number, number][] = [[500, 3500]];
		const stepped = (steps: FootStep[], f: 0 | 1) =>
			steps.filter((s) => s.foot === f && s.t0 > 500 && s.t0 < 3500).length;
		// (Without it, both feet step round - what this is about.)
		const loose = footsteps(inOf(at, 4000, yaw));
		assert.isAtLeast(stepped(loose, 0), 1);
		assert.isAtLeast(stepped(loose, 1), 1);
		const steps = footsteps({ ...inOf(at, 4000, yaw), held });
		const pivots = ([0, 1] as const).filter((f) =>
			steps.some((s) => s.foot === f && s.t0 <= 500 && s.t1 >= 3500),
		);
		assert.strictEqual(pivots.length, 1);
		const free = pivots[0] === 0 ? 1 : 0;
		assert.isAtLeast(stepped(steps, free), 1);
		// (And once it is out of his hands, he steps with either.)
		const after = footsteps({ ...inOf(at, 4000, yaw), held: [[500, 1200]] });
		assert.isAtLeast(stepped(after, 0), 1);
		assert.isAtLeast(stepped(after, 1), 1);
	});

	// Caught walking, he pulls up and turns: once the rule has him set (see
	// noCarry.ts), one foot stays down till it leaves his hands.
	test("set after his steps on the move: his pivot foot stays down", () => {
		const at = pathOf({ x: 40, y: 25 }, 4000, (t) =>
			t < 1000 ? [4, 0] : t < 1600 ? [4 * (1 - (t - 1000) / 600), 0] : [0, 0],
		);
		const yaw = (t: number) => 1.6 * Math.min(1, Math.max(0, (t - 1800) / 800));
		const after = (steps: FootStep[]) =>
			new Set(
				steps.filter((s) => s.t0 > 1700 && s.t0 < 3800).map((s) => s.foot),
			);
		// (Without it, he turns round on both.)
		assert.strictEqual(after(footsteps(inOf(at, 4000, yaw))).size, 2);
		const steps = footsteps({ ...inOf(at, 4000, yaw), held: [[1600, 3800]] });
		assert.strictEqual(after(steps).size, 1);
	});

	// Taking the ball in on the run, whatever part of his stride he is in:
	// two steps with it, thrown; one, put down on his dribble (NBA rule 10,
	// section XIII).
	test("caught on the run: thrown in two steps, on his dribble before the second", () => {
		const at = pathOf({ x: 20, y: 25 }, 4000, () => [14, 0]);
		const yaw = () => 0;
		// (Held longer than so many steps of his own take: one more down in
		// that time, his feet not timed to it.)
		const own = footsteps(inOf(at, 4000, yaw)).filter((s) => s.t0 > 1500);
		const beat = own[1]!.t0 - own[0]!.t0;
		for (let has = 1500; has < 2200; has += 40) {
			for (const [on, beats] of [
				[2, 2.5],
				[1, 1.5],
			] as const) {
				const gone = has + beats * beat;
				const steps = footsteps({
					...inOf(at, 4000, yaw),
					held: [[Infinity, gone, has, 2, on]],
				});
				const down = steps.filter((s) => s.t0 > has && s.t0 < gone);
				assert.isAtMost(down.length, on, `caught at ${has}, ${on}`);
			}
		}
	});

	// Or stopping on them: the foot his first step comes down on is his
	// pivot foot (or the one he was on as he had it, if he stays on that),
	// there till the ball leaves his hands.
	test("caught on the go and pulling up: his first step is his pivot foot", () => {
		const stop = (t: number) => Math.min(1, Math.max(0, (t - 1700) / 600));
		const at = pathOf({ x: 40, y: 25 }, 5000, (t) => [7 * (1 - stop(t)), 0]);
		const yaw = (t: number) => 1.6 * Math.min(1, Math.max(0, (t - 2600) / 800));
		for (let has = 1800; has < 2100; has += 40) {
			const steps = footsteps({
				...inOf(at, 5000, yaw),
				held: [[2400, 4000, has, 2, 2]],
			});
			const first = steps.find((s) => s.t0 > has)!;
			assert.isDefined(
				steps.find((s) => s.t0 <= first.t0 && s.t1 >= 4000),
				`caught at ${has}`,
			);
		}
	});

	// Off from a stand (see HE LOADS, AND GOES), straight on, side on or back
	// the way he faces away from: both feet down as he starts to move, one of
	// them well behind him and the other not left back with it - and up one
	// after the other once he is on his way, never crossed.
	test("off from a stand: he pushes off a foot set behind him, both down", () => {
		const set = 1500;
		for (const push of [12, 18]) {
			for (const way of [0, 1.2, -1.2]) {
				const at = pathOf({ x: 40, y: 25 }, 4000, (t) => {
					const v = Math.min(15, (Math.max(0, t - set) / 1000) * push);
					return [v * Math.cos(way), v * Math.sin(way)];
				});
				const yaw = (t: number) => way * clamp01((t - set + 200) / 400);
				const steps = run(at, 4000, yaw);
				const said = `push ${push} way ${way.toFixed(1)}`;
				// (As he passes 2.5 feet a second.)
				const go = set + 2500 / push;
				const down = steps.filter((s) => s.t0 <= go && s.t1 > go);
				assert.strictEqual(down.length, 2, said);
				const his = at(go);
				const behind = down.map(
					(s) => (his.x - s.x) * Math.cos(way) + (his.y - s.y) * Math.sin(way),
				);
				assert.isAbove(Math.max(...behind), 1.2, said);
				assert.isBelow(Math.min(...behind), 0.7, said);
				// (Up off both of them in good time, one and then the other: the second
				// as the first comes through to land - .43 s over 5 to 6 feet, as NBA
				// men's first steps off a burst on film.)
				const ups = down.map((s) => s.t1).sort((a, b) => a - b);
				assert.isAbove(ups[0]!, go, said);
				assert.isBelow(ups[1]!, go + 540, said);
				assert.isAbove(ups[1]! - ups[0]!, 40, said);
			}
		}
	});

	// (Strolling off, he only steps.)
	test("off at a walk: nothing set behind him for it", () => {
		const at = pathOf({ x: 40, y: 25 }, 4000, (t) => [
			4 * clamp01((t - 1500) / 800),
			0,
		]);
		const before = run(at, 4000, () => 0).filter((s) => s.t0 < 1500);
		assert.isTrue(before.every((s) => s.t0 <= 0));
	});

	test("run into, set for it: down on both feet, wide, before he is, and on them through it", () => {
		// In at 8 ft/s, still easing on at 2 as he is run into, off again at 10.
		const at = pathOf({ x: 20, y: 25 }, 4000, (t) => [
			t < 1000
				? 8
				: t < 1500
					? 8 - (6 * (t - 1000)) / 500
					: t < 2200
						? 2
						: Math.min(10, 2 + ((t - 2200) * 8) / 500),
			0,
		]);
		// (Square across the way of a man coming at him from ahead or the side.)
		for (const yaw of [0, Math.PI / 2, -Math.PI / 2]) {
			const steps = footsteps({
				...inOf(at, 4000, () => yaw),
				braces: [{ at: 1800, wide: 1.6 }],
			});
			const down = [0, 1].map((f) =>
				steps.findLast((s) => s.foot === f && s.t0 <= 1800)!,
			) as [FootStep, FootStep];
			const apart = Math.hypot(down[0].x - down[1].x, down[0].y - down[1].y);
			assert.isAtLeast(apart, 2.2, "wide");
			// (His right foot on his right.)
			assert.isAbove(
				(down[1].x - down[0].x) * Math.sin(yaw) +
					(down[0].y - down[1].y) * Math.cos(yaw),
				2.2,
				"square",
			);
			for (const s of down) {
				assert.isAtMost(s.t0, 1750);
				assert.isAtLeast(s.t1, 1950);
			}
			// ... and off them after it, on in stride.
			assert.isAtLeast(steps.filter((s) => s.t0 > 2200).length, 4);
		}
	});

	test("going by too fast to be set: no base, his stride unbroken", () => {
		const at = pathOf({ x: 10, y: 25 }, 3000, () => [14, 0]);
		const plain = footsteps(inOf(at, 3000, () => 0));
		const by = footsteps({
			...inOf(at, 3000, () => 0),
			braces: [{ at: 1500, wide: 1.6 }],
		});
		assert.deepStrictEqual(by, plain);
	});
});
