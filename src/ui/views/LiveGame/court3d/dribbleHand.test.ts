import { assert, describe, test } from "vitest";
import { footsteps, type StepIn } from "./possession/footsteps.ts";
import { stepsPerSecond } from "./possession/gait.ts";
import {
	bodyOf,
	bounceSpot,
	DOWN,
	dribbleDepth,
	posed,
	skeleton,
	underPalm,
	type AnimName,
	type Limb,
} from "./poses.ts";

// A basketball's radius (feet).
const BALL = 0.39;
// How he is about it: easy (calm), working his man (ready), with room.
const WAYS: { calm: number; ready: number; open: number }[] = [
	{ calm: 0, ready: 0, open: 0 },
	{ calm: 1, ready: 0, open: 1 },
	{ calm: 0, ready: 1, open: 0 },
	{ calm: 0.5, ready: 0.5, open: 0.5 },
];
const body = bodyOf();
const at = (
	anim: AnimName,
	phase: number,
	bounce: number,
	way: (typeof WAYS)[number],
	flair = 0.5,
) =>
	skeleton(
		body,
		posed(
			anim,
			phase,
			bounce,
			"R",
			0,
			undefined,
			0,
			0,
			way.calm,
			flair,
			way.ready,
			way.open,
		),
	);
// Round from straight down toward the way he faces (degrees): 90 is level.
const slope = (a: { f: number; u: number }, b: { f: number; u: number }) =>
	(Math.atan2(b.f - a.f, a.u - b.u) * 180) / Math.PI;
const forearm = (arm: Limb) => slope(arm.mid, arm.end);

describe("3D dribble: the hand on the ball, the other arm, his base", () => {
	test("his hand stays on the ball as it pushes it down, and comes back up with it", () => {
		for (const anim of ["dribbleIdle", "dribbleWalk", "dribble"] as const) {
			for (const way of WAYS) {
				const top = underPalm(at(anim, 0.2, 0, way).armR);
				// (The ball under his palm at the top, down to the floor.)
				const fall = top.u - BALL;
				// Going down, his palm is on it: where the ball is, the first of
				// the way - not gone on down ahead of it, nor left up above it.
				for (const ph of [0.03, 0.06, 0.09, 0.12]) {
					const palm = underPalm(at(anim, 0.2, ph, way).armR);
					const ball = fall * dribbleDepth(ph);
					assert.closeTo(
						top.u - palm.u,
						ball,
						0.06,
						`${anim} ${JSON.stringify(way)} ${ph}: palm ${(top.u - palm.u).toFixed(2)} ft down, ball ${ball.toFixed(2)}`,
					);
				}
				// Never under it: his palm no lower than the ball, all the way
				// round.
				let most = 0;
				for (let ph = 0; ph < 1; ph += 0.02) {
					const palm = underPalm(at(anim, 0.2, ph, way).armR);
					const down = top.u - palm.u;
					most = Math.max(most, down);
					assert.isAtMost(
						down,
						fall * dribbleDepth(ph) + 0.06,
						`${anim} ${JSON.stringify(way)} ${ph}: palm below the ball`,
					);
				}
				assert.isAtLeast(most, 0.45, `${anim}: a push, not a pat`);
				// Let go, his hand stays down after it until it is on its way
				// back up - not back up at the top waiting while it is still at
				// the floor.
				const low = underPalm(at(anim, 0.2, DOWN + 0.03, way).armR);
				assert.isAtLeast(
					top.u - low.u,
					0.7 * most,
					`${anim} ${JSON.stringify(way)}: his hand back up with the ball at the floor`,
				);
				// And it is there to take it at the top.
				const late = underPalm(at(anim, 0.2, 0.97, way).armR);
				assert.isAtMost(top.u - late.u, 0.08, `${anim}: late to it`);
			}
		}
	});

	test("his other arm hangs bent by his side, the hand by his thigh - not held out in front of him", () => {
		for (const anim of ["dribbleIdle", "dribbleWalk"] as const) {
			for (const way of WAYS) {
				for (const flair of [0.03, 0.2, 0.5, 0.8, 0.98]) {
					for (let phase = 0; phase < 1; phase += 0.125) {
						const sk = at(anim, phase, 0.3, way, flair);
						const tag = `${anim} ${JSON.stringify(way)} flair ${flair} phase ${phase}`;
						// The forearm down and forward from the elbow - level, or
						// up, it is a tray carried out in front of him.
						assert.isBelow(forearm(sk.armL), 58, `${tag}: forearm`);
						// The hand no higher than his waist, and not reached out
						// ahead of his shoulder (which is out over his knees, leant
						// in over the ball).
						assert.isBelow(
							sk.armL.end.u - sk.pelvis.u,
							0.75,
							`${tag}: hand up`,
						);
						assert.isBelow(
							sk.armL.end.f - sk.armL.root.f,
							0.95,
							`${tag}: hand out`,
						);
					}
				}
			}
		}
	});

	test("pushing it up the floor, his other arm is carried bent by his hip - not pumped far back behind him", () => {
		for (const way of WAYS) {
			let most = -Infinity;
			let least = Infinity;
			for (let phase = 0; phase < 1; phase += 0.05) {
				const sk = at("dribble", phase, 0.3, way);
				const tag = `${JSON.stringify(way)} phase ${phase.toFixed(2)}`;
				const arm = sk.armL;
				// The upper arm swung so far back (degrees from straight down),
				// at the most - not driven back behind him all but level.
				const upper = slope(arm.root, arm.mid);
				most = Math.max(most, upper);
				least = Math.min(least, upper);
				assert.isAbove(upper, -35, `${tag}: upper arm back`);
				// Bent about a right angle: the forearm forward of straight down
				// - not hanging straight down off a straight arm.
				assert.isAbove(forearm(arm), 35, `${tag}: forearm`);
				assert.isBelow(forearm(arm), 115, `${tag}: forearm up`);
				// The hand by his hip, never back behind it.
				assert.isAbove(arm.end.f - sk.pelvis.f, -0.3, `${tag}: hand back`);
			}
			// Swinging with his stride a little, not still.
			assert.isAbove(most - least, 12, `${JSON.stringify(way)}: swing`);
			assert.isBelow(most - least, 50, `${JSON.stringify(way)}: swing`);
		}
	});

	test("backing up with it he is in his dribble still - not a defender's backpedal", () => {
		const KEYS = ["hipN", "kneeN", "hipF", "kneeF", "lean"] as const;
		for (const way of WAYS) {
			for (let phase = 0; phase < 1; phase += 0.125) {
				const back = posed(
					"back",
					phase,
					0.3,
					"R",
					0,
					undefined,
					0,
					0,
					way.calm,
					0.5,
					way.ready,
					way.open,
				);
				const walk = posed(
					"dribbleWalk",
					1 - phase,
					0.3,
					"R",
					0,
					undefined,
					0,
					0,
					way.calm,
					0.5,
					way.ready,
					way.open,
				);
				for (const k of KEYS) {
					assert.closeTo(back[k], walk[k], 1e-9, `${k} at ${phase}`);
				}
				// (His other arm as walking it: by his thigh.)
				assert.isBelow(forearm(skeleton(body, back).armL), 58);
			}
		}
		// Without the ball, a backpedal is a backpedal.
		const plain = posed("back", 0.25);
		const walk = posed("dribbleWalk", 0.75);
		assert.isAbove(
			Math.abs(plain.kneeN - walk.kneeN) + Math.abs(plain.lean - walk.lean),
			1,
		);
	});

	test("working his man, he stands on a wide base and bounces it out past his feet", () => {
		const INCHES = 78;
		const stood = (base: number): StepIn => ({
			from: 0,
			to: 3000,
			// (A step in to where he stands, then stood.)
			at: (t) => ({ x: Math.min(t, 600) * 0.004, y: 25 }),
			yaw: () => 0,
			stance: () => false,
			base: () => base,
			cadence: (mode, v) =>
				stepsPerSecond(
					mode === "walk" ? "walk" : mode === "back" ? "backpedal" : "run",
					v,
					INCHES,
				),
			height: INCHES / 12,
		});
		// (How far apart his feet are, across him, as it ends.)
		const apart = (base: number) => {
			const steps = footsteps(stood(base));
			const last = ([0, 1] as const).map((f) =>
				steps.filter((s) => s.foot === f).at(-1)!,
			);
			return Math.abs(last[0]!.y - last[1]!.y);
		};
		const plain = apart(0);
		const wide = apart(1);
		assert.isBelow(plain, 1.3, "anybody stood");
		assert.isAbove(wide, 1.35, "a handler working his man");
		assert.isAbove(wide - plain, 0.25);
		assert.isBelow(wide, 2, "not the splits");
		// The ball goes down out past the wider feet, stood by his hip.
		const [f0, s0] = bounceSpot(0.5, 4);
		const [f1, s1] = bounceSpot(0.5, 4, 0, 0, 0.37);
		assert.closeTo(f1, f0, 1e-9);
		assert.isAbove(s1 - s0, 0.25);
		// (Each foot's middle that far out, a shoe 0.35 ft wide, the ball.)
		assert.isAbove(s1, wide / 2 + 0.17 + BALL - 0.05);
	});
});
