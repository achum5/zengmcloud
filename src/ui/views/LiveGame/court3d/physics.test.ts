import { assert, describe, test } from "vitest";
import { RIM_R, RIM_Z, rimX, type Pt3, type Side } from "./geometry.ts";
import {
	findShot,
	kindOf,
	playAt,
	playShot,
	SAMPLE_MS,
	spinAlong,
	spinOffFloor,
	shotTurns,
	turnAt,
	turnsOf,
	type ShotKind,
} from "./physics.ts";

// The same numbers every run.
const seeded = (seed: number) => () => {
	seed = (Math.imul(seed, 1103515245) + 12345) | 0;
	return ((seed >>> 8) & 0xffffff) / 0x1000000;
};

// Spots round the floor at the left rim (display team 0 attacks it): a
// three, jumpers and floaters, a hook, a layup off the glass.
const spots: { from: Pt3; flight: [number, number] }[] = [
	{ from: { x: 5.25 + 23.5, y: 25, z: 8.2 }, flight: [1000, 1150] },
	{ from: { x: 12, y: 3.5, z: 8.2 }, flight: [980, 1120] },
	{ from: { x: 18, y: 31, z: 7.9 }, flight: [740, 860] },
	{ from: { x: 10, y: 17, z: 7.9 }, flight: [640, 760] },
	{ from: { x: 9, y: 28, z: 7.2 }, flight: [520, 620] },
	{ from: { x: 6.2, y: 22.4, z: 8.5 }, flight: [380, 560] },
];

const through = (pts: number[], side: Side) => {
	for (let i = 0; i < pts.length; i += 3) {
		const rho = Math.hypot(pts[i]! - rimX(side), pts[i + 1]! - 25);
		if (pts[i + 2]! < RIM_Z - 0.5 && rho < RIM_R - 0.12) {
			return true;
		}
	}
	return false;
};

describe("3D ball at the rim", () => {
	test("dropped through the middle of the hoop, it goes in clean - slowed by the net, down to the floor", () => {
		const p = playShot(
			0,
			{ x: rimX(0), y: 25, z: RIM_Z + 1 },
			{ x: 0, y: 0, z: -8 },
		);
		assert.isTrue(p.made);
		assert.strictEqual(kindOf(p), "swish");
		assert.isBelow(p.end.p.z, 0.5);
		// Through the net it comes down slower than it would have fallen.
		const free = Math.sqrt(8 * 8 + 2 * 32.2 * (RIM_Z + 1 - 0.39));
		assert.isBelow(-p.end.v.z, free - 2);
		assert.isTrue(through(p.pts, 0));
	});

	test("held harder the faster it comes: out of the net nearly the same from any height", () => {
		const outAt = (z: number) =>
			-playShot(0, { x: rimX(0), y: 25, z: RIM_Z + 1 }, { x: 0, y: 0, z }).end.v
				.z;
		// (A three from way up against a layup dropped over the rim: 14 ft/s
		// apart going in.)
		assert.isBelow(outAt(-20) - outAt(-6), 3);
		assert.isAbove(outAt(-20), outAt(-6));
	});

	test("short, it comes back off the front of the rim", () => {
		const p = playShot(
			0,
			{ x: rimX(0) + 2.5, y: 25, z: RIM_Z + 1.5 },
			{ x: -7, y: 0, z: -4 },
		);
		assert.isFalse(p.made);
		assert.isAbove(p.touches.length, 0);
		assert.isTrue(p.touches[0]!.rim);
		const hit = p.touches[0]!;
		const q = playAt(p.pts, hit.t, p.impacts);
		assert.closeTo(
			Math.hypot(q.x - hit.at.x, q.y - hit.at.y, q.z - hit.at.z),
			0.416,
			1e-9,
		);
		// Back the way it came.
		assert.isAbove(p.end.v.x, 0);
		assert.isFalse(through(p.pts, 0));
	});

	test("thrown at the glass, it comes off it", () => {
		const p = playShot(
			0,
			{ x: rimX(0) + 3, y: 25, z: RIM_Z + 2.5 },
			{ x: -14, y: 0, z: 0 },
		);
		const glass = p.touches.find((h) => !h.rim);
		assert.isDefined(glass);
		const q = playAt(p.pts, glass!.t, p.impacts);
		assert.closeTo(q.x - glass!.at.x, 0.39, 1e-9);
		assert.closeTo(glass!.at.x, rimX(0) - 1.25, 0.01);
	});

	test("glass and rim friction start turning the ball only after contact", () => {
		for (const [x, vx, vz] of [
			[5, -12, -5],
			[7.75, -7, -4],
		] as const) {
			const p = playShot(
				0,
				{ x, y: 25, z: 11.5 },
				{ x: vx, y: 0, z: vz },
				undefined,
				0,
			);
			const { turns, impactTurns } = shotTurns(p);
			const t = p.touches[0]!.t;
			for (const ms of [t - 1, t]) {
				assert.deepEqual(turnAt(turns, ms, impactTurns), [1, 0, 0, 0]);
			}
			assert.isAbove(Math.abs(turnAt(turns, t + 2, impactTurns)[2]), 0.005);
			assert.equal(turns.length / 4, p.pts.length / 3);
		}
	});

	test("playback follows both contacts between samples", () => {
		const pts = [0, 0, 0, 1, 0, 0];
		const hits = [2, 2, 0, 0, 6, 0, 0, 0];
		assert.equal(playAt(pts, 1, hits).x, 1);
		assert.equal(playAt(pts, 4, hits).x, 1);
		assert.equal(playAt(pts, 8, hits).x, 0.5);
		assert.equal(playAt(pts, SAMPLE_MS, hits).x, 1);
		assert.equal(playAt(pts, 4).x, 0.4);
	});

	test("the same shot plays out the same way every time", () => {
		const a = findShot(
			0,
			spots[2]!.from,
			spots[2]!.flight,
			{ made: false },
			seeded(7),
		);
		const b = findShot(
			0,
			spots[2]!.from,
			spots[2]!.flight,
			{ made: false },
			seeded(7),
		);
		assert.isDefined(a);
		assert.deepEqual(a!.play.pts, b!.play.pts);
		assert.deepEqual(a!.aim, b!.aim);
	});

	test("a shot is found going the way the sim says it went - and looking it", () => {
		const wanted: { made: boolean; kinds: ShotKind[] }[] = [
			{ made: true, kinds: ["swish"] },
			{ made: true, kinds: ["rim"] },
			{ made: false, kinds: ["rimOut", "rollOut"] },
			{ made: false, kinds: ["brick"] },
			{ made: false, kinds: ["off", "rimOut", "brick"] },
		];
		let right = 0;
		let all = 0;
		spots.forEach(({ from, flight }, s) => {
			wanted.forEach((want, w) => {
				for (let k = 0; k < 4; k++) {
					const f = findShot(
						0,
						from,
						flight,
						want,
						seeded(s * 97 + w * 13 + k),
					);
					assert.isDefined(f, `spot ${s} ${JSON.stringify(want)}`);
					const p = f!.play;
					assert.strictEqual(p.made, want.made);
					assert.strictEqual(through(p.pts, 0), want.made);
					// A miss is off the iron or the glass, not an air ball.
					if (!want.made) {
						assert.isAbove(p.touches.length, 0);
					}
					// Written down on the beat, from where it was handed over.
					assert.strictEqual(p.pts.length % 3, 0);
					assert.closeTo((p.pts.length / 3 - 1) * SAMPLE_MS, p.end.t, 1e-6);
					assert.deepEqual(playAt(p.pts, 0), f!.p);
					right += want.kinds.includes(f!.kind) ? 1 : 0;
					all += 1;
				}
			});
		});
		assert.isAbove(right / all, 0.85);
	});

	test("off the glass from the side, a layup banks in", () => {
		let banks = 0;
		for (let k = 0; k < 20; k++) {
			const f = findShot(
				0,
				spots[5]!.from,
				spots[5]!.flight,
				{ made: true, kinds: ["bank"] },
				seeded(500 + k),
			);
			banks += f?.kind === "bank" ? 1 : 0;
		}
		assert.isAbove(banks, 12);
	});

	test("a miss comes off toward the man who gets the rebound", () => {
		let near = 0;
		let all = 0;
		for (const toward of [
			{ x: 11, y: 18 },
			{ x: 11, y: 32 },
			{ x: 4, y: 31 },
			{ x: 4, y: 19 },
		]) {
			for (let k = 0; k < 10; k++) {
				const f = findShot(
					0,
					spots[k % 4]!.from,
					spots[k % 4]!.flight,
					{ made: false, toward },
					seeded(900 + k),
				)!;
				// Where it comes down into a rebounder's reach.
				const e = f.play.end;
				const drop = Math.max(0, e.p.z - 7.4);
				const tau = (e.v.z + Math.sqrt(e.v.z ** 2 + 2 * 32.2 * drop)) / 32.2;
				const at = { x: e.p.x + e.v.x * tau, y: e.p.y + e.v.y * tau };
				// Nearer him than the spot across the rim from him.
				const mirror = { x: 2 * rimX(0) - toward.x, y: 50 - toward.y };
				near +=
					Math.hypot(at.x - toward.x, at.y - toward.y) <
					Math.hypot(at.x - mirror.x, at.y - mirror.y)
						? 1
						: 0;
				all += 1;
			}
		}
		assert.isAbove(near / all, 0.8);
	});

	// Down the inside of the ring, its middle inside the iron: it has gone
	// through. (It was counted a miss, and fell on through the net and the
	// floor till it drifted out from under the ring 2 ft down.)
	test("hugging the inside of the ring on its way down, it is in - and nothing goes through the floor", () => {
		const p = playShot(
			0,
			{ x: rimX(0), y: 25 + RIM_R - 0.06, z: RIM_Z - 0.3 },
			{ x: 0, y: 0, z: -3 },
		);
		assert.isTrue(p.made);
		for (const [k, { from, flight }] of spots.entries()) {
			for (let n = 0; n < 12; n++) {
				const found = findShot(
					0,
					from,
					flight,
					{ made: n % 3 === 0 },
					seeded(500 + k * 37 + n),
				);
				const pts = found?.play.pts ?? [];
				for (let i = 2; i < pts.length; i += 3) {
					assert.isAtLeast(pts[i]!, 0.38, `spot ${k} try ${n}`);
				}
			}
		}
	});

	// Its spin is the physics' own, one for every point of its path: sat on
	// the iron, barely moving, it is barely turning - rolling, not spinning
	// in place as it was (a flat 2 turns a second drawn on it the whole way).
	test("barely moving on the iron, barely turning", () => {
		let slow = 0;
		for (const [k, { from, flight }] of spots.entries()) {
			for (let n = 0; n < 40; n++) {
				const f = findShot(
					0,
					from,
					flight,
					{ made: n % 4 === 0 },
					seeded(3000 + k * 101 + n),
				);
				if (!f) {
					continue;
				}
				const { pts, ws } = f.play;
				assert.strictEqual(ws.length, pts.length);
				const turns = turnsOf(ws);
				assert.strictEqual(turns.length, (pts.length / 3) * 4);
				for (let i = 0; i < turns.length; i += 4) {
					const m = Math.hypot(
						turns[i]!,
						turns[i + 1]!,
						turns[i + 2]!,
						turns[i + 3]!,
					);
					assert.closeTo(m, 1, 1e-6);
				}
				for (let i = 3; i < pts.length - 3; i += 3) {
					const rho = Math.hypot(pts[i]! - rimX(0), pts[i + 1]! - 25);
					if (Math.hypot(rho - RIM_R, pts[i + 2]! - RIM_Z) > 0.42) {
						continue;
					}
					const speed =
						Math.hypot(
							pts[i + 3]! - pts[i - 3]!,
							pts[i + 4]! - pts[i - 2]!,
							pts[i + 5]! - pts[i - 1]!,
						) /
						((2 * SAMPLE_MS) / 1000);
					if (speed < 1.5) {
						slow += 1;
						// Rolling at that speed is under 4 radians a second.
						assert.isBelow(Math.hypot(ws[i]!, ws[i + 1]!, ws[i + 2]!), 6);
					}
				}
			}
		}
		assert.isAbove(slow, 0);
	});

	test("on the floor, backspin is turned toward rolling the way it goes", () => {
		// Coming down moving forward (+x) with backspin (about -y).
		const w = spinOffFloor({ x: 10, y: 0, z: -12 }, { x: 0, y: -12, z: 0 });
		// Rolling forward is about +y: the floor has taken the backspin off.
		assert.isAbove(w.y, -12);
		assert.closeTo(w.x, 0, 1e-9);
		// Already rolling the way it goes, nothing changes.
		const rolling = spinOffFloor(
			{ x: 3.9, y: 0, z: -5 },
			{ x: 0, y: 3.9 / 0.39, z: 0 },
		);
		assert.closeTo(rolling.y, 10, 1e-6);
	});

	test("loose on the floor, it skids into a roll - and in the air, nothing turns its spin", () => {
		// Sliding along the floor at 6 ft/s with no spin, for a second.
		const pts: number[] = [];
		for (let k = 0; k <= 100; k++) {
			pts.push((6 * k * SAMPLE_MS) / 1000, 25, 0.39);
		}
		const ws = spinAlong(pts, { x: 0, y: 0, z: 0 });
		assert.strictEqual(ws.length, pts.length);
		// Rolling by the end: 6 / 0.39 radians a second about +y.
		assert.closeTo(ws.at(-2)!, 6 / 0.39, 0.01);
		// Not all at once: the floor's grip takes a moment.
		assert.isBelow(ws[3 * 3 + 1]!, 6 / 0.39 / 2);
		// Up in the air the whole way: spinning on as it was.
		const air: number[] = [];
		for (let k = 0; k <= 50; k++) {
			const s = (k * SAMPLE_MS) / 1000;
			air.push(6 * s, 25, 9 + 10 * s - 16.1 * s * s);
		}
		const w = spinAlong(air, { x: 1, y: -12, z: 0.5 });
		assert.deepEqual(w.slice(-3), [1, -12, 0.5]);
	});
});

describe("backboard edges", () => {
	const toward = (side: Side, y: number, z: number) => {
		const dir = side === 0 ? -1 : 1;
		return playShot(
			side,
			{ x: rimX(side) + dir * 0.25, y, z },
			{ x: dir * 12, y: 0, z: 0 },
			100,
			0,
		);
	};

	test("a partial overlap kicks sideways off the edge at either basket", () => {
		for (const side of [0, 1] as const) {
			for (const sign of [-1, 1]) {
				const p = toward(side, 25 + sign * 3.2, 11.5);
				assert.equal(p.touches.length, 1);
				const hit = p.touches[0]!;
				assert.isFalse(hit.rim);
				assert.equal(hit.at.y, 25 + sign * 3);
				assert.isAbove(sign * p.end.v.y, 5);
				assert.isAbove((side === 0 ? 1 : -1) * p.end.v.x, 0);
				assert.isBelow(hit.hard, 12);
			}
		}
	});

	test("underside contact pushes down and the top corner pushes up and out", () => {
		const low = toward(0, 27, 9.35);
		assert.equal(low.touches[0]!.at.z, 9.5);
		assert.isBelow(low.end.v.z, -7);
		const corner = toward(1, 28.15, 13.2);
		assert.deepEqual(corner.touches[0]!.at, { x: 90, y: 28, z: 13 });
		assert.isAbove(corner.end.v.z, 0);
		assert.isAbove(corner.end.v.y, 0);
	});

	// (A ball in a man's hand up at the glass - a dunk under it - can start
	// a play with its middle a little through the face: it comes out the
	// court's side, never on through to the back.)
	test("a ball started a little through the glass comes out the front", () => {
		for (const side of [0, 1] as const) {
			const dir = side === 0 ? -1 : 1;
			const glass = rimX(side) + dir * 1.25;
			const p = playShot(
				side,
				{ x: glass + dir * 0.1, y: 25, z: 11 },
				{ x: dir * 2, y: 0, z: -2 },
				100,
				0,
			);
			// (After where it starts.)
			for (let i = 3; i < p.pts.length; i += 3) {
				assert.isAbove(-dir * (p.pts[i]! - glass), 0.38, `${side} ${i / 3}`);
			}
		}
	});

	test("a sphere clearing the diagonal of the corner stays untouched", () => {
		const p = toward(0, 28.36, 13.38);
		assert.equal(p.touches.length, 0);
		assert.equal(p.end.v.x, -12);
		assert.equal(p.end.v.y, 0);
	});
});
