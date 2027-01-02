import { assert, test } from "vitest";
import {
	defensiveBrake,
	driveFrom,
	driven,
	poseOf,
	type PlayerState,
} from "./evaluate.ts";
import { bodyOf, posed, skeleton } from "./poses.ts";

test("a cut carries the previous lean into a defensive shuffle", () => {
	const state: PlayerState = {
		pid: 7,
		team: 0,
		shown: true,
		moving: true,
		x: 12,
		y: 10,
		z: 0,
		yaw: 0,
		phase: 0.3,
		anim: "shuffle",
	};
	for (const w of [1, 0.75, 0.5, 0.25, 0]) {
		const from = { anim: "run" as const, phase: 0.2, w };
		const flat = poseOf({ ...state, from });
		const cut = poseOf({ ...state, from: { ...from, bank: -1 } });
		assert.closeTo(cut.tilt - flat.tilt, -13 * w, 1e-8);
		assert.closeTo(cut.twist - flat.twist, -5 * w, 1e-8);
	}
});

test("defensive braking absorbs a stop without pumping the arms", () => {
	const q = posed("shuffle", 0.2);
	const stop = driven(q, defensiveBrake(-1), true);
	assert.closeTo(stop.kneeN - q.kneeN, 8, 1e-8);
	assert.equal(stop.shN, q.shN);
	assert.equal(defensiveBrake(1), 0);
});

test("a waiting receiver raises his arms before setting his wrists", () => {
	const at = (w: number) => posed("ready", 0.4, undefined, undefined, w);
	const start = at(0);
	const mid = at(0.5);
	const end = at(1);
	assert.isAbove((mid.shN - start.shN) / (end.shN - start.shN), 0.5);
	assert.isBelow((mid.wrN - start.wrN) / (end.wrN - start.wrN), 0.5);
	assert.equal(mid.kneeN, start.kneeN);
	assert.equal(end.wrN, 50);
});

test("braking preserves ankle reach through both halves of the stride", () => {
	const body = bodyOf();
	for (const anim of ["shuffle", "run", "sprint", "jog", "dribble"] as const) {
		const brake = anim === "shuffle" ? defensiveBrake(-1) : -1;
		for (let i = 0; i < 100; i++) {
			const p = posed(anim, i / 100);
			const before = skeleton(body, p);
			const after = skeleton(body, driven(p, brake, true));
			for (const leg of ["legR", "legL"] as const) {
				const a = before[leg];
				const b = after[leg];
				const kept = b.end.f - b.root.f - (a.end.f - a.root.f);
				if (Math.abs(kept) <= 0.0002) {
					continue;
				}
				// Sat back, his ankle folded as far as one goes, his heel comes
				// up - onto the ball of that foot, which stays where it was: see
				// poses.ts JOINT_MOST. (The foot he is flat on: rolling up off
				// it, or in the air, it goes with his hips.)
				if (a.end.u > 0.2) {
					continue;
				}
				const ball = b.tip!.f - b.root.f - (a.tip!.f - a.root.f);
				assert.closeTo(ball, 0, 0.0105);
				assert.closeTo(b.tip!.u, a.tip!.u, 0.01);
			}
		}
	}
});

test("a lifted leg stays free and an extended trailing leg bends only within reach", () => {
	const p = { ...posed("sprint", 0.3), hipF: 0, kneeF: 110 };
	const q = driven(p, -1, true, [1, 0]);
	assert.equal(q.hipN, p.hipN);
	assert.equal(q.kneeN, p.kneeN);
	assert.isAbove(q.kneeF, p.kneeF);
	assert.isBelow(q.kneeF, p.kneeF + 24);
});

test("stopping and restarting ease through every sample boundary", () => {
	const speed = (t: number) => (t < 0 || t >= 400 ? 15 : 0);
	const h = 0.001;
	for (let t = -50; t <= 800; t += 50) {
		const a = driveFrom(speed, t - h);
		const c = driveFrom(speed, t + h);
		assert.isBelow(Math.abs(c - a), 0.0001);
	}
	assert.equal(driveFrom(speed, 0), 0);
	assert.equal(driveFrom(speed, 180), -1);
	assert.equal(driveFrom(speed, 400), 0);
	assert.equal(driveFrom(speed, 600), 1);
});

test("drive follows the weighted acceleration delay and reads only past speeds", () => {
	for (const t of [400, 415, 439.9, 440, 478]) {
		let reads = 0;
		const drive = driveFrom((at) => {
			reads++;
			assert.isAtMost(at, t);
			return 10 * (at / 1000) ** 2;
		}, t);
		// The 200 ms difference measures acceleration at its midpoint.
		const acceleration = (20 * (t - 100 - 100)) / 1000;
		assert.closeTo(drive, (acceleration / 28 - 0.08) / 0.92, 1e-10);
		assert.equal(reads, 8);
	}
});

test("explicit drive windows still sample the requested instant", () => {
	const speed = (t: number) => (t < 0 ? 15 : 0);
	assert.equal(driveFrom(speed, 0, 200, [0]), -1);
	assert.equal(driveFrom(speed, 0, 200, [10]), 0);
});

test("a hard stop spreads knee flexion over frames at common playback rates", () => {
	for (const fps of [30, 60, 120]) {
		const dt = 1000 / fps;
		for (let offset = 0; offset < 60; offset += 5) {
			const speed = (t: number) => (t < offset ? 15 : 0);
			const p = posed("run", 0);
			let prior = p.kneeN;
			for (let t = 0; t < 500; t += dt) {
				const knee = driven(p, driveFrom(speed, t), false).kneeN;
				assert.isAtMost(Math.abs(knee - prior), 6 * (30 / fps));
				prior = knee;
			}
		}
	}
});

test(
	"stride height stays continuous into pickups, rebound tucks and seats",
	{ timeout: 60_000 },
	async () => {
		const { compileStepped } = await import("./testGame.ts");
		const { evalPlayer } = await import("./evaluate.ts");
		const { tl } = compileStepped("b", 70);
		const seen = new Set<string>();
		for (const tr of tl.tracks.values()) {
			for (const a of tr.acts) {
				if (
					a.anim !== "pickup" &&
					a.anim !== "board" &&
					a.anim !== "chairDown"
				) {
					continue;
				}
				const before = evalPlayer(tl, tr.pid, a.t0 - 0.01);
				const after = evalPlayer(tl, tr.pid, a.t0 + 0.01);
				if (!before.shown || !after.shown || after.anim === before.anim) {
					continue;
				}
				seen.add(a.anim);
				// Allow a small phase sampling difference at the blend boundary.
				assert.isBelow(Math.abs(after.z - before.z), 0.05);
			}
		}
		assert.equal(seen.size, 3);
	},
);

// Down to a ball on the floor in his own time, from as soon as he is done with
// what he was doing: his hips never come down faster than they could fall.
test(
	"he bends down for a ball on the floor, he does not drop to it",
	{ timeout: 60_000 },
	async () => {
		const { compileStepped } = await import("./testGame.ts");
		const { evalPlayer, withBody } = await import("./evaluate.ts");
		const { tl } = compileStepped("b", 70);
		const body = bodyOf(79, 215);
		const DT = 1000 / 60;
		let seen = 0;
		for (const tr of tl.tracks.values()) {
			for (const [i, a] of tr.acts.entries()) {
				// (Free for it a while before.)
				if (
					a.anim !== "pickup" ||
					(tr.acts[i - 1]?.t1 ?? -Infinity) > a.t0 - 100
				) {
					continue;
				}
				seen++;
				let was: number | undefined;
				let most = 0;
				for (let t = a.t0; t < a.t0 + (a.t1 - a.t0) * 0.6; t += DT) {
					const st = withBody(evalPlayer(tl, tr.pid, t), body);
					const hips = st.z + skeleton(body, poseOf(st)).pelvis.u;
					most = Math.max(most, (((was ?? hips) - hips) / DT) * 1000);
					was = hips;
				}
				assert.isBelow(most, 11, `${tr.pid} at ${Math.round(a.t0)}`);
			}
		}
		assert.isAbove(seen, 1);
	},
);
