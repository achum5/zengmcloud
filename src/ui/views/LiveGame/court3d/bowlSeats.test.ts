import { assert, describe, test } from "vitest";
import { type Bowl, parseBowl } from "./bowlData.ts";
import { linear, seatSeen } from "./bowlGl.ts";
import {
	mixOf,
	seatDrawn,
	seatParts,
	seatsAlong,
	type SeatRun,
} from "./bowlSeats.ts";
import { MAIN_RIG, makeCamera } from "./camera.ts";

// The bowl as bowl.py exports it.
const load = async (): Promise<Bowl> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/bowl.bin");
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

const triangles = (index: Uint16Array) =>
	Array.from({ length: index.length / 3 }, (_, t) =>
		[...index.subarray(t * 3, t * 3 + 3)].join(),
	).sort();

describe("as much of each seat as can be seen", async () => {
	const bowl = await load();
	const model = bowl.seatModel!;
	const parts = seatParts(model);
	const all = (1 << parts.flats.length) - 1;
	const drawn = (mix: number) =>
		parts.index.subarray(parts.at[mix]!, parts.at[mix + 1]!);
	// (Which way each of them looks: the front of its back, its pan.)
	const looks = (d: readonly [number, number, number]) =>
		parts.flats.reduce(
			(bits, f, k) =>
				(f.n[0] * d[0] + f.n[1] * d[1] + f.n[2] * d[2]) / Math.hypot(...f.n) >
				0.95
					? bits | (1 << k)
					: bits,
			0,
		);
	const front = looks([0, 1, 0]);
	const rear = looks([0, -1, 0]);
	const cam = makeCamera({ x: 47, y: 25, width: 50 }, 390, 293, MAIN_RIG);
	const from = (x: number, y: number, z: number) => ({
		...cam,
		pos: { ...cam.pos, x, y, z },
	});
	const see = (ch: Bowl["chunks"][number], c: typeof cam, W = 780) =>
		seatDrawn(parts, bowl, ...ch.seat, c, W);

	test("each flat of it once, every mixture of them its own triangles", () => {
		assert.strictEqual(parts.flats.length, model.index.length / 6);
		assert.deepEqual(triangles(drawn(all)), triangles(model.index));
		assert.strictEqual(drawn(0).length, 0);
		for (let mix = 0; mix <= all; mix++) {
			assert.deepEqual(
				triangles(drawn(mix)),
				parts.flats
					.flatMap((f, k) =>
						mix & (1 << k)
							? f.tris.map((t) => [...model.index.subarray(t, t + 3)].join())
							: [],
					)
					.sort(),
			);
			assert.strictEqual(mixOf(parts, mix), drawn(mix).length);
		}
	});

	const far = bowl.chunks
		.filter((ch) => !ch.near && ch.seat[1] > 0 && ch.box[4]! < 0)
		.sort((a, b) => a.box[2]! - b.box[2]!);

	test("across the floor the front of its back, never the rear of it", () => {
		for (const ch of far) {
			const mix = see(ch, cam);
			assert.strictEqual(mix & front, front);
			assert.strictEqual(mix & rear, 0);
			assert.isBelow(mixOf(parts, mix), mixOf(parts, all));
		}
	});

	test("from behind it the rear of its back, never the front of it", () => {
		const ch = far[0]!;
		const mix = see(ch, from((ch.box[0]! + ch.box[3]!) / 2, -120, 20));
		assert.strictEqual(mix & rear, rear);
		assert.strictEqual(mix & front, 0);
	});

	test("the pan from over it, not from level with it", () => {
		const pan = looks([0, 0, 1]);
		const ch = far[0]!;
		const x = (ch.box[0]! + ch.box[3]!) / 2;
		const flat = see(ch, from(x, 60, 6), 780);
		const over = see(ch, from(x, 5, 60), 1500);
		assert.strictEqual(over & pan, pan);
		assert.notStrictEqual(flat & pan, pan);
	});

	test("fewer of them the smaller the picture, never none", () => {
		for (const ch of far) {
			let was = all;
			for (const W of [3000, 1500, 780, 390, 100, 10]) {
				const mix = see(ch, cam, W);
				assert.isAbove(mix, 0);
				assert.isAtMost(mixOf(parts, mix), mixOf(parts, was));
				was = mix;
			}
		}
	});

	test("the next ones along in the same draw, where that is cheaper", () => {
		const few = 1;
		const runs: SeatRun[] = [];
		seatsAlong(parts, runs, 0, 10, few);
		seatsAlong(parts, runs, 10, 10, few | 2);
		assert.deepEqual(runs, [{ at: 0, n: 20, mix: few | 2 }]);
		// (Not next to them; far more of them.)
		seatsAlong(parts, runs, 40, 10, few | 2);
		seatsAlong(parts, runs, 50, 1000, few);
		assert.deepEqual(
			runs.map((r) => r.at),
			[0, 40, 50],
		);
	});
});

test("a light seat keeps its color, a dark one is seen as it was", () => {
	const grey = (c: readonly number[]) =>
		c[0]! * 0.2126 + c[1]! * 0.7152 + c[2]! * 0.0722;
	for (const dark of ["#1c1d20", "#a81218", "#1f45a8", "#b5823c"]) {
		const own = linear(dark);
		const g = grey(own);
		for (const [i, v] of seatSeen(dark).entries()) {
			assert.closeTo(v, (own[i]! + g) / 2, 1e-9);
		}
	}
	// Gold: hardly any blue in it, and no lighter than a dark seat's shine
	// makes that.
	const gold = seatSeen("#e0a526");
	assert.isBelow(gold[2] / gold[0], 0.1);
	assert.isBelow(grey(gold), 0.15);
});
