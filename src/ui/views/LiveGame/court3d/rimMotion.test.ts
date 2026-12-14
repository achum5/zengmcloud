import { assert, test } from "vitest";
import { dunkHeight } from "./dunkFlight.ts";
import type { CourtTimeline, Track } from "./director.ts";
import { BALL_R, bodyPoint, handWorld, withBody, finishImpactAt, onRim, poseOf, type PlayerState } from "./evaluate.ts";
import { type AnimName, bodyOf, holdBall, mirror, poseNow, skeleton } from "./poses.ts";

const body = bodyOf();
const single = [
	"dunk1",
	"dunkPump1",
	"dunk1Wing",
	"windmill",
	"tomahawk",
] as const;

const hang = (anim: AnimName, left: boolean, grip: number) => {
	const p = poseNow(anim, 0.56);
	const sk = skeleton(body, left ? mirror(p) : p);
	const st: PlayerState = {
		pid: 7,
		team: 0,
		shown: true,
		moving: true,
		x: 0,
		y: 0,
		z: 2.5,
		yaw: 0,
		phase: 0.56,
		anim,
		mirror: left,
		dunk: { leap: 3, rim: { x: 1, y: left ? -1 : 1, z: 10 }, grip },
	};
	return { sk, held: onRim(sk, st, body) };
};

test("one-arm dunks keep the balancing arm free throughout a mirrored hang", () => {
	for (const anim of single) {
		for (const left of [true, false]) {
			for (const grip of [0.25, 0.75, 1]) {
				const { sk, held } = hang(anim, left, grip);
				assert.strictEqual(
					held[left ? "armR" : "armL"],
					sk[left ? "armR" : "armL"],
				);
				assert.notStrictEqual(
					held[left ? "armL" : "armR"],
					sk[left ? "armL" : "armR"],
				);
			}
		}
		const slam = poseNow(anim, 0.446);
		const catchRim = poseNow(anim, 0.502);
		assert.isBelow(catchRim.shF, slam.shF);
		assert.isBelow(Math.abs(catchRim.shF - slam.shF), 25);
	}
});

test("two-hand finishes keep both grips and misses have neither", () => {
	for (const anim of ["dunk", "dunkPump", "tomahawkTwo"] as const) {
		const { sk, held } = hang(anim, false, 1);
		assert.notStrictEqual(held.armR, sk.armR);
		assert.notStrictEqual(held.armL, sk.armL);
		const miss = hang(anim, false, 0);
		assert.strictEqual(miss.sk, miss.held);
	}
});

test("underhand finishes separate at takeoff and mirror the ball through release", () => {
	for (const anim of ["scoop", "fingerRoll"] as const) {
		for (let i = 0; i <= 60; i++) {
			const q = poseNow(anim, i / 100);
			const { ball, sk } = holdBall(body, q, anim);
			const left = holdBall(body, mirror(q), anim, true, true).ball;
			assert.closeTo(left.s, -ball.s, 1e-8);
			assert.closeTo(left.f, ball.f, 1e-8);
			assert.closeTo(left.u, ball.u, 1e-8);
			if (i >= 24) {
				assert.isBelow(ball.s, -0.5);
				assert.closeTo(sk.armL.end.f, skeleton(body, q).armL.end.f, 1e-8);
			}
		}
	}
});

test("one-foot finishes load the plant, drive the opposite knee and extend into takeoff", () => {
	for (const anim of [
		"layup",
		"scoop",
		"fingerRoll",
		"reverseLayup",
		"floater",
	] as const) {
		for (const left of [false, true]) {
			const at = (t: number) => {
				const p = poseNow(anim, t);
				const sk = skeleton(body, left ? mirror(p) : p);
				return left ? sk.legR : sk.legL;
			};
			const start = at(0);
			const plant = at(0.1);
			const off = at(0.24);
			assert.isBelow(plant.root.u, start.root.u - 0.08);
			assert.isAbove(off.root.u, plant.root.u + 0.3);
			assert.isAbove(start.end.f, 0);
			assert.isBelow(off.end.f, 0);
			assert.closeTo(plant.end.u, start.end.u, 1e-6);
			assert.isAbove(poseNow(anim, 0.24).hipN, 65);
		}
	}
});

test("dunk flight keeps every contact height and falls through intermediate keys without stopping", () => {
	const made = [
		[0, 0],
		[0.16, 0],
		[0.4, 4.48],
		[0.445, 4.43],
		[0.502, 3.93],
		[0.66, 3.8],
		[0.9, 0],
		[1, 0],
	] as const;
	const missed = [
		[0, 0],
		[0.16, 0],
		[0.419, 4.48],
		[0.567, 3.68],
		[0.81, 0],
		[1, 0],
	] as const;
	for (const keys of [made, missed]) {
		for (const [t, z] of keys) {
			assert.closeTo(dunkHeight(keys, t), z, 1e-10);
		}
		const h = 1e-7;
		for (const [t, z] of keys.slice(3, -2)) {
			const before = (z - dunkHeight(keys, t - h)) / h;
			const after = (dunkHeight(keys, t + h) - z) / h;
			assert.isBelow(after, 0);
			assert.closeTo(before, after, 0.001);
		}
		const peak = keys[2][0];
		let prior = dunkHeight(keys, peak);
		for (let i = 1; i <= 600; i++) {
			const z = dunkHeight(keys, peak + (1 - peak) * (i / 600));
			assert.isAtMost(z, prior + 1e-10);
			assert.isAtLeast(z, 0);
			prior = z;
		}
	}
});

test("only an opponent closing hard during the gather produces an impact", () => {
	const track = (pid: number, team: 0 | 1, x: number): Track => ({
		pid, team, start: { x, y: 10 }, moves: [], acts: [], arms: [],
		faces: [], looks: [], shown: [[0, true]],
	});
	const shooter = track(1, 0, 0);
	shooter.moves.push({
		t0: 0, t1: 400, from: shooter.start, to: { x: 4, y: 10 },
		anim: "run", steady: true,
	});
	const game = (other: Track) => ({
		tracks: new Map([[1, shooter], [2, other]]),
	}) as CourtTimeline;
	const slow = track(2, 1, 6.2);
	slow.moves.push({
		t0: 400, t1: 900, from: slow.start, to: { x: 5.2, y: 10 },
		anim: "run", steady: true,
	});
	assert.equal(finishImpactAt(game(slow), shooter, 800, 0, 0), undefined);
	const tl = game(track(2, 1, 5));
	const hit = finishImpactAt(tl, shooter, 440, 0, 0)!;
	assert.isBelow(hit[0], -0.8);
	assert.closeTo(hit[1], 0, 1e-8);
	const side = finishImpactAt(tl, shooter, 440, Math.PI / 2, 0)!;
	assert.closeTo(side[1], hit[0], 1e-8);
	assert.equal(finishImpactAt(tl, shooter, 440, 0, 400), undefined);
	assert.equal(finishImpactAt(tl, shooter, 900, 0, 0), undefined);
	assert.equal(finishImpactAt(game(track(2, 0, 5)), shooter, 440, 0, 0), undefined);
	assert.equal(finishImpactAt(game(track(2, 1, 8)), shooter, 440, 0, 0), undefined);
});

test("the free elbow braces without changing the shot, then the torso yields and recovers", () => {
	for (const anim of ["layup", "powerLayup", "layupHop", "layupClutch", "reverseLayup",
		"fingerRoll", "scoop", "floater", "floaterKick"] as const) {
		const release = anim.startsWith("floater") ? 0.5 : 0.6;
		for (const left of [true, false]) {
			const state: PlayerState = {
				pid: 7, team: 0, shown: true, moving: true, x: 0, y: 0, z: 1,
				yaw: 0, anim, phase: release, mirror: left,
			};
			const hit: [number, number] = [-0.6, left ? 0.8 : -0.8];
			for (let i = 0; i <= 12; i++) {
				const st = { ...state, phase: release - i / 100, holding: true };
				const open = poseOf(st);
				const braced = poseOf({ ...st, finishHit: hit });
				const a = holdBall(body, open, anim, false, left).ball;
				const b = holdBall(body, braced, anim, false, left).ball;
				assert.closeTo(a.f, b.f, 1e-8);
				assert.closeTo(a.s, b.s, 1e-8);
				assert.closeTo(a.u, b.u, 1e-8);
				if (i === 0) {
					const free = left ? "elN" : "elF";
					assert.isAbove(braced[free], open[free] + 10);
				}
			}
			const air = { ...state, phase: release + 0.12 };
			const bent = poseOf({ ...air, finishHit: hit });
			assert.isBelow(bent.lean, poseOf(air).lean - 4);
			assert.closeTo(bent.tilt - poseOf(air).tilt, 11 * hit[1], 1e-8);
			const land = { ...state, phase: 0.93, z: 0 };
			assert.deepEqual(poseOf({ ...land, finishHit: hit }), poseOf(land));
		}
	}
});

test("blocks meet the ball on the palm, for either hand and every reach", () => {
	for (const anim of ["block", "blockSwat", "blockTwo"] as const) {
		for (const inches of [68, 78, 86]) {
			const b = bodyOf(inches);
			for (const left of [false, true]) {
				const st: PlayerState = {
					pid: 1, team: 0, shown: true, moving: true,
					x: 88, y: 25, z: 2.5, yaw: 2.1, phase: 0.42, anim, mirror: left,
				};
				const sk = skeleton(b, poseOf(st));
				const arm = left ? sk.armL : sk.armR;
				const wrist = bodyPoint(st, arm.end);
				const tip = bodyPoint(st, arm.tip!);
				const ball = handWorld(st, b, left ? "far" : "near");
				const x = tip.x - wrist.x;
				const y = tip.y - wrist.y;
				const z = tip.z - wrist.z;
				const dx = ball.x - wrist.x;
				const dy = ball.y - wrist.y;
				const dz = ball.z - wrist.z;
				const u = (dx * x + dy * y + dz * z) / (x * x + y * y + z * z);
				assert.isAbove(u, 0.4);
				assert.isBelow(u, 0.7);
				assert.closeTo(Math.hypot(dx - u*x, dy - u*y, dz - u*z), BALL_R + b.H * 0.016, 1e-8);
			}
		}
	}
});

test("blockers load the knees before extending through the shot", () => {
	for (const anim of ["block", "blockSwat", "blockTwo"] as const) {
		const hips = (t: number) => skeleton(body, poseNow(anim, t)).pelvis.u;
		assert.isBelow(hips(0.06), hips(0) - 0.1);
		assert.isAbove(hips(0.4), hips(0.06) + 0.3);
		assert.isAbove(poseNow(anim, 0.22).elN, 30);
		assert.isBelow(poseNow(anim, 0.42).elN, 5);
	}
});

test("two-handed gathers stay centered and clear the head through the slam", () => {
	for (const anim of ["dunk", "dunkKnee", "dunkPump", "dunk360", "tomahawkTwo"] as const) {
		for (const h of [68, 78, 86]) {
			const b = bodyOf(h);
			for (let i = 0; i <= 89; i++) {
				const { ball, sk } = holdBall(b, poseNow(anim, i / 200), anim);
				const gap = Math.hypot(
					ball.f - sk.head.f, ball.s - sk.head.s, ball.u - sk.head.u,
				);
				assert.isAbove(gap, b.headR + BALL_R);
				assert.isBelow(Math.abs(ball.s), 0.1);
				assert.isBelow(sk.armR.end.s, ball.s);
				assert.isAbove(sk.armL.end.s, ball.s);
			}
		}
	}
});

test("the rim supports a hanging dunker only once, even if evaluated again", () => {
	const st: PlayerState = {
		pid: 1, team: 0, shown: true, moving: true, anim: "dunk",
		x: 0, y: 0, z: 3.8, yaw: 0, phase: 0.6,
		dunk: { leap: 4.48, rim: { x: 1.8, y: 0.6, z: 10.05 }, grip: 1 },
	};
	const held = withBody(st, body);
	assert.isAbove(held.x, st.x);
	assert.isAbove(held.z, st.z);
	assert.strictEqual(withBody(held, body), held);
	const free = withBody({ ...st, dunk: { ...st.dunk!, grip: 0 } }, body);
	assert.equal(free.x, st.x);
	assert.equal(free.y, st.y);
});
