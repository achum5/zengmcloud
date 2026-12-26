import { assert, describe, test } from "vitest";
import { boxInSight, chunkBowl } from "./bowlChunks.ts";
import { type BowlAnchors, bowlMatrix, parseBowl } from "./bowlData.ts";
import { MAIN_RIG, makeCamera, type Rig, type Shot } from "./camera.ts";

// The bowl as bowl.py exports it.
const load = async (file = "bowl") => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}.bin`);
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

const inBox = (box: Float32Array, x: number, y: number, z: number) =>
	x >= box[0]! - 1e-3 &&
	y >= box[1]! - 1e-3 &&
	z >= box[2]! - 1e-3 &&
	x <= box[3]! + 1e-3 &&
	y <= box[4]! + 1e-3 &&
	z <= box[5]! + 1e-3;

describe("the bowl in pieces", () => {
	test("every triangle and seat in one piece, in order, in its box; the near side's last", async () => {
		const bowl = await load();
		const u = bowl.unit;
		let t = 0;
		let s = 0;
		let near = false;
		for (const ch of bowl.chunks) {
			assert.strictEqual(ch.tri[0], t);
			assert.strictEqual(ch.seat[0], s);
			// (The far side's all before the near side's.)
			assert.isTrue(!near || ch.near);
			near = ch.near;
			for (let i = ch.tri[0]; i < ch.tri[0] + ch.tri[1]; i++) {
				const p = bowl.index[i]! * 3;
				assert.isTrue(
					inBox(
						ch.box,
						bowl.pos[p]! * u,
						bowl.pos[p + 1]! * u,
						bowl.pos[p + 2]! * u,
					),
				);
			}
			for (let j = ch.seat[0]; j < ch.seat[0] + ch.seat[1]; j++) {
				for (const box of [ch.box, ch.seatBox]) {
					assert.isTrue(
						inBox(
							box,
							bowl.seat[j * 4]! * u,
							bowl.seat[j * 4 + 1]! * u,
							bowl.seat[j * 4 + 2]! * u,
						),
					);
				}
			}
			if (ch.near) {
				assert.isAtLeast(ch.tri[0], bowl.opaque - bowl.near.opaque);
				assert.isAtLeast(ch.seat[0], bowl.seats - bowl.near.seats);
			} else {
				assert.isAtMost(ch.tri[0] + ch.tri[1], bowl.opaque - bowl.near.opaque);
				assert.isAtMost(ch.seat[0] + ch.seat[1], bowl.seats - bowl.near.seats);
			}
			t += ch.tri[1];
			s += ch.seat[1];
		}
		assert.strictEqual(t, bowl.opaque);
		assert.strictEqual(s, bowl.seats);
		assert.isAbove(bowl.chunks.length, 40);
	});

	test("only put in order: the same triangles and seats, each seat's light still its own", () => {
		// (A small one: two triangles and three seats on each side.)
		const pos = new Int16Array([
			0, 0, 0, 10, 0, 0, 0, 10, 0, 90, 40, 0, 80, 40, 0, 90, 30, 0, 40, 60, 80,
			50, 60, 80, 40, 60, 90, 0, 45, 0, 10, 45, 0, 0, 45, 10,
		]);
		const index = new Uint32Array([6, 7, 8, 0, 1, 2, 3, 4, 5, 9, 10, 11]);
		const seat = new Int16Array([
			90, 0, 5, 1, 5, 0, 5, 2, 50, -10, 40, 3, 50, 60, 5, 4, 0, 60, 5, 5, 90,
			60, 5, 6,
		]);
		const seatLight = new Uint8Array(seat.length).map(
			(_, i) => seat[i - (i % 4) + 3]! * 10,
		);
		const bowl = {
			unit: 1,
			pos,
			index: index.slice(),
			opaque: 12,
			seats: 6,
			seat: seat.slice(),
			seatLight: seatLight.slice(),
			near: { opaque: 3, seats: 3 },
			rows: [],
			anchors: {} as BowlAnchors,
		};
		const chunks = chunkBowl(bowl);
		const tris = (ix: Uint32Array, from: number, to: number) =>
			Array.from({ length: (to - from) / 3 }, (_, k) =>
				[...ix.subarray(from + k * 3, from + k * 3 + 3)].join(","),
			).sort();
		assert.deepEqual(tris(bowl.index, 0, 9), tris(index, 0, 9));
		assert.deepEqual(tris(bowl.index, 9, 12), tris(index, 9, 12));
		const rows = (a: Int16Array, l: Uint8Array, from: number, to: number) =>
			Array.from({ length: to - from }, (_, k) =>
				[
					...a.subarray((from + k) * 4, (from + k) * 4 + 4),
					l[(from + k) * 4],
				].join(","),
			).sort();
		assert.deepEqual(
			rows(bowl.seat, bowl.seatLight, 0, 3),
			rows(seat, seatLight, 0, 3),
		);
		assert.deepEqual(
			rows(bowl.seat, bowl.seatLight, 3, 6),
			rows(seat, seatLight, 3, 6),
		);
		assert.isTrue(chunks.some((c) => c.near));
	});

	// (Coleman Coliseum's roof has strips from one side of it to the other.)
	test("what runs across the whole building doesn't put seats in sight with it", async () => {
		const bowl = await load("bowl-coleman");
		const across = (box: Float32Array) =>
			Math.max(box[3]! - box[0]!, box[4]! - box[1]!);
		const sat = bowl.chunks.filter((ch) => ch.seat[1] > 0);
		assert.isAbove(Math.max(...sat.map((ch) => across(ch.box))), 200);
		assert.isBelow(Math.max(...sat.map((ch) => across(ch.seatBox))), 90);
	});

	test("each piece in sight of a camera that sees any of it, the pieces behind it not", async () => {
		const bowl = await load();
		const u = bowl.unit;
		const views: [Shot, Rig][] = [
			[{ x: 47, y: 24, width: 46 }, MAIN_RIG],
			[
				{ x: 47, y: 20, z: 6, width: 60 },
				{
					back: 0,
					high: 0,
					slide: 0,
					upright: false,
					at: { x: 47, y: 55.5, z: 4.8 },
				} as Rig,
			],
			[
				{ x: 97, y: 25, width: 30, z: 3 },
				{
					back: 0,
					high: 0,
					slide: 0,
					upright: false,
					at: { x: 70, y: 30, z: 12 },
				} as Rig,
			],
		];
		for (const [shot, rig] of views) {
			const cam = makeCamera(shot, 753, 566, rig);
			const m = bowlMatrix({ ...cam, upright: false });
			let left = 0;
			for (const ch of bowl.chunks) {
				const shown = boxInSight(m, ch.box);
				left += shown ? 0 : 1;
				if (shown) {
					continue;
				}
				// (No seat of one left out on the picture.)
				for (let j = ch.seat[0]; j < ch.seat[0] + ch.seat[1]; j++) {
					const x = bowl.seat[j * 4]! * u;
					const y = bowl.seat[j * 4 + 1]! * u;
					const z = bowl.seat[j * 4 + 2]! * u;
					const cw = m[3]! * x + m[7]! * y + m[11]! * z + m[15]!;
					const cx = m[0]! * x + m[4]! * y + m[8]! * z + m[12]!;
					const cy = m[1]! * x + m[5]! * y + m[9]! * z + m[13]!;
					assert.isFalse(cw > 0 && Math.abs(cx) <= cw && Math.abs(cy) <= cw);
				}
			}
			assert.isAbove(left, 0);
		}
	});
});
