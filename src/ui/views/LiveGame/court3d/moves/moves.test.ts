import { assert, beforeAll, describe, test } from "vitest";
import { bodyOf } from "../poses.ts";
import {
	AT,
	fitAt,
	J,
	type Move,
	mirrorOf,
	pack,
	smoothedOf,
	unpack,
} from "./library.ts";
import { bankFor, libraryOf } from "./load.ts";
import { anklesOf, plantedAt, plantsOf, PLANT, toWorld } from "./plant.ts";
import { K, offAt, play, playedAt, type Spot, STEP } from "./player.ts";
import { joinedMoves, type MoveSeg } from "./read.ts";
import { carriedOn } from "./retarget.ts";
import { withMovesAsked } from "./stage.ts";

// A made-up man walking ahead and swaying, `n` frames.
const walker = (n: number): Move => {
	const root = new Float32Array(n * 4);
	const joints = new Float32Array(n * J * 3);
	for (let i = 0; i < n; i++) {
		const sway = 0.04 * Math.sin(i / 3);
		const turn = 0.12 * Math.sin(i / 3);
		root.set([sway, i * 0.04, Math.sin(turn), Math.cos(turn)], i * 4);
		for (let k = 0; k < J; k++) {
			const o = (i * J + k) * 3;
			joints[o] = (k % 2 === 0 ? 0.1 : -0.1) + 0.01 * Math.sin(i + k);
			joints[o + 1] = (k / J) * 1.8;
			joints[o + 2] = 0.05 * Math.cos(i / 5 + k);
		}
	}
	return { name: "w", kind: "move", fps: 30, n, root, joints };
};

// Joint `k` of frame `i` on the capture's floor.
const onFloor = (m: Move, i: number, k: number) => {
	const o = i * 4;
	const [x, z, fx, fz] = [
		m.root[o]!,
		m.root[o + 1]!,
		m.root[o + 2]!,
		m.root[o + 3]!,
	];
	const q = (i * J + k) * 3;
	const left = m.joints[q]!;
	const fwd = m.joints[q + 2]!;
	return [x + fwd * fx + left * fz, z + fwd * fz - left * fx] as const;
};

describe("the library", () => {
	test("packs and reads back", () => {
		const m = walker(40);
		const [back] = unpack(pack([m]).buffer as ArrayBuffer);
		assert.strictEqual(back!.n, 40);
		for (let d = 0; d < m.joints.length; d++) {
			assert.closeTo(back!.joints[d]!, m.joints[d]!, 1e-3);
		}
		for (let d = 0; d < m.root.length; d++) {
			assert.closeTo(back!.root[d]!, m.root[d]!, 1e-3);
		}
	});

	test("smoothed, every joint is where it was on the floor", () => {
		const m = walker(60);
		const s = smoothedOf(m);
		for (let i = 0; i < m.n; i += 7) {
			for (let k = 0; k < J; k++) {
				const a = onFloor(m, i, k);
				const b = onFloor(s, i, k);
				assert.closeTo(a[0], b[0], 1e-5);
				assert.closeTo(a[1], b[1], 1e-5);
			}
		}
		// (And where it goes has no sway in it.)
		const mid = s.root[30 * 4]!;
		assert.isBelow(Math.abs(mid), 0.01);
	});

	test("the other way round, twice, is the same man", () => {
		const m = walker(20);
		const back = mirrorOf(mirrorOf(m));
		for (let d = 0; d < m.joints.length; d++) {
			assert.closeTo(back.joints[d]!, m.joints[d]!, 1e-6);
		}
	});

	test("a jump is not fit for the court", () => {
		const m = walker(5);
		const up = new Float32Array(m.joints);
		for (const k of [AT.ltibia, AT.rtibia]) {
			up[(2 * J + k) * 3 + 1] = 0.4;
		}
		assert.isFalse(fitAt({ ...m, joints: up }, 2));
	});
});

describe("played along a path", () => {
	let lib: Move[];
	beforeAll(async () => {
		const importNode = (name: string) => import(/* @vite-ignore */ name);
		const fs = await importNode("node:fs");
		const zlib = await importNode("node:zlib");
		const raw: Uint8Array = zlib.gunzipSync(
			fs.readFileSync(
				new URL(
					"../../../../../../public/img/moves/library.bin",
					import.meta.url,
				),
			),
		);
		lib = libraryOf(
			raw.buffer.slice(
				raw.byteOffset,
				raw.byteOffset + raw.byteLength,
			) as ArrayBuffer,
		);
	});
	const price = [Infinity, Infinity, 1, Infinity, Infinity];

	test("a jog: captured, feet held where they land, bones his own length", () => {
		const bank = bankFor(lib);
		const b = bodyOf();
		const leg = b.thigh + b.shin;
		const n = 60;
		// (8 ft/s up the floor, bending left.)
		const at = (j: number): Spot => {
			const t = j / 10;
			const yaw = 0.15 * t;
			return {
				x: (8 / 0.15) * Math.sin(yaw),
				y: (8 / 0.15) * (1 - Math.cos(yaw)),
				yaw,
				price: j < n ? price : undefined,
			};
		};
		const keys = play(bank, leg, n, at);
		let on = 0;
		for (let j = 0; j < n; j++) {
			if (keys[j * K]! >= 0) {
				on++;
			}
			const off = offAt(keys, j);
			assert.isAtMost(Math.hypot(off.x, off.y), 0.71);
			assert.isAtMost(Math.abs(off.yaw), 0.36);
		}
		assert.isAbove(on, n * 0.9);
		const near = (k: number) => {
			const s = at(k / STEP);
			const o = offAt(keys, k / STEP);
			return { x: s.x + o.x, y: s.y + o.y, yaw: s.yaw + o.yaw };
		};
		const plants = plantsOf(lib, keys, b, near);
		assert.isAbove(plants.length / PLANT, 8);
		const j = new Float32Array(J * 3);
		// Each held foot, frame by frame, where it was held.
		let worst = 0;
		for (let p = 0; p < plants.length / PLANT; p++) {
			const o = p * PLANT;
			const right = plants[o] === 0;
			let first: { x: number; y: number } | undefined;
			for (let k = plants[o + 1]!; k <= plants[o + 2]!; k++) {
				if (!playedAt(lib, keys, k / STEP, j)) {
					break;
				}
				const spot = near(k);
				const sk = plantedAt(lib, keys, b, carriedOn(b, j).sk, spot, plants, k);
				const l = right ? sk.legR : sk.legL;
				const w = toWorld(spot, l.end);
				first ??= w;
				worst = Math.max(worst, Math.hypot(w.x - first.x, w.y - first.y));
				for (const limb of [sk.legR, sk.legL]) {
					const th = Math.hypot(
						limb.mid.f - limb.root.f,
						limb.mid.s - limb.root.s,
						limb.mid.u - limb.root.u,
					);
					assert.closeTo(th, b.thigh, 1e-3);
				}
			}
		}
		assert.isBelow(worst, 0.05);
		// (And his ankles as plant.ts sees them are where carriedOn puts them.)
		playedAt(lib, keys, 20, j);
		const a = anklesOf(b, j);
		const sk = carriedOn(b, j).sk;
		assert.closeTo(a.r.f, sk.legR.end.f, 1e-6);
		assert.closeTo(a.l.u, sk.legL.end.u, 1e-6);
	});

	test("held back to the path before his own pose", () => {
		const bank = bankFor(lib);
		const b = bodyOf();
		const leg = b.thigh + b.shin;
		const n = 40;
		const at = (j: number): Spot => ({
			x: 0,
			y: j * 1.1,
			yaw: Math.PI / 2 + 0.3 * Math.sin(j / 4),
			price: j < 30 ? price : undefined,
		});
		const keys = play(bank, leg, n, at);
		for (let j = 30; j < n; j++) {
			assert.strictEqual(keys[j * K], -1);
			const off = offAt(keys, j);
			assert.strictEqual(off.x, 0);
		}
		const last = offAt(keys, 29);
		assert.isBelow(Math.hypot(last.x, last.y), 0.05);
	});
});

describe("staged", () => {
	test("game parts' moves join where each man's is the later part's", () => {
		const seg = (lo: number, hi: number): MoveSeg => ({
			t0: lo,
			lo,
			hi,
			keys: new Float32Array(K),
			plants: new Float32Array(0),
		});
		const a = new Map([[1, [seg(0, 1000)]]]);
		const b = new Map([[1, [seg(800, 2000)]]]);
		const j = joinedMoves(a, b, () => 900)!.get(1)!;
		assert.deepEqual(
			j.map((s) => [s.lo, s.hi]),
			[
				[0, 900],
				[900, 2000],
			],
		);
	});

	test("not asked for: the part as it is, no moves", () => {
		const tl = { tracks: new Map(), end: 0 } as never;
		const out = withMovesAsked(() => tl)({ events: [], players: [] } as never);
		assert.strictEqual(out, tl);
		assert.isUndefined((out as { moves?: unknown }).moves);
	});
});
