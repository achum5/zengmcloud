import { assert, describe, test } from "vitest";
import { type Bowl, parseBowl } from "./bowlData.ts";
import { fanLooks, seatCrowd, type FanPool } from "./bowlFans.ts";
import type { Camera } from "./camera.ts";
import { SPOT_STANDS } from "./cameraView.ts";
import { COURT_H } from "./geometry.ts";
import { nearRowPeople } from "./nearRowPeople.ts";
import { nearRowsInView, rowFinder } from "./nearRows.ts";

const load = async (file: string) => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}.bin`);
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};
const at = (y: number, z: number) => ({ pos: { x: 47, y, z } }) as Camera;
// (The TV camera's stand: see cameraView.ts SPOT_STANDS.)
const TV = at(COURT_H + SPOT_STANDS.tv.back, SPOT_STANDS.tv.height);
const BUILDINGS = [
	"bowl",
	"bowl-garden",
	"bowl-cleveland",
	"bowl-charlotte",
	"bowl-newyork",
	"bowl-losangeles",
	"bowl-goldenstate",
	"bowl-miami",
	"bowl-philadelphia",
	"bowl-chicago",
	"bowl-dallas",
	"bowl-denver",
	"bowl-toronto",
	"bowl-phoenix",
	"bowl-sanantonio",
	"bowl-milwaukee",
	"bowl-oklahomacity",
	"bowl-houston",
	"bowl-minnesota",
	"bowl-detroit",
	"bowl-indiana",
	"bowl-brooklyn",
	"bowl-college2",
	// (Baskets folded up over its rows.)
	"bowl-hammel",
];

describe("the near side's front rows", () => {
	test("in every building, one behind and over another, from the front of the stands", async () => {
		for (const file of BUILDINGS) {
			const { rows } = await load(file);
			assert.isAtLeast(rows.length, 6, file);
			assert.isBelow(rows[0]!.back, 4, file);
			for (const [i, r] of rows.entries()) {
				if (i > 0) {
					assert.isAbove(r.back, rows[i - 1]!.back, file);
					assert.isAbove(r.z, rows[i - 1]!.z, file);
				}
			}
		}
	});

	test("first in each piece of the near side: as many of its seats as are in them, nothing over them", async () => {
		for (const file of BUILDINGS) {
			const bowl = await load(file);
			const { unit: u, rows } = bowl;
			const rowOf = rowFinder(rows, bowl.anchors);
			let seats = 0;
			for (const ch of bowl.chunks) {
				assert.strictEqual(!!ch.rows, ch.near);
				if (!ch.rows) {
					continue;
				}
				for (let r = 0; r < rows.length; r++) {
					assert.isAtLeast(ch.rows.tri[r]!, r ? ch.rows.tri[r - 1]! : 0);
					assert.isAtLeast(ch.rows.seat[r]!, r ? ch.rows.seat[r - 1]! : 0);
					assert.strictEqual(ch.rows.tri[r]! % 3, 0);
				}
				const n = ch.rows.seat.at(-1)!;
				seats += n;
				for (let s = ch.seat[0]; s < ch.seat[0] + n; s++) {
					const row = rowOf(bowl.seat[s * 4]! * u, bowl.seat[s * 4 + 1]! * u);
					assert.isBelow(row, rows.length);
				}
				// (None hung over the row it is in: not in it.)
				for (const [r, tris] of ch.rows.tri.entries()) {
					for (let i = ch.tri[0]; i < ch.tri[0] + tris; i++) {
						assert.isBelow(
							bowl.pos[bowl.index[i]! * 3 + 2]! * u,
							rows[r]!.z + 5.1,
							file,
						);
					}
				}
			}
			assert.isAbove(seats, 200, file);
		}
	});

	test("as many as can be looked out over: none from the floor, none that hide more of it than those courtside do", async () => {
		for (const file of BUILDINGS) {
			const bowl = await load(file);
			assert.strictEqual(nearRowsInView(at(20, 6), bowl), 0);
			assert.strictEqual(nearRowsInView(at(55, 5), bowl), 0);
			const n = nearRowsInView(TV, bowl);
			assert.isAtLeast(n, 4, file);
			const last = bowl.rows[n - 1]!;
			const y = bowl.anchors.y1 + last.back;
			const { pos } = TV;
			// Where what he sees over their heads begins.
			const over = pos.y - ((pos.y - y) * pos.z) / (pos.z - last.z - 2.85);
			assert.isAbove(over, COURT_H - 8.5, file);
		}
	});

	test("no more than fill the foot of the picture: past the last, its own seats out of it - or no further row's would be", async () => {
		const seatsAt = (bowl: Bowl, i: number) => {
			const { pos } = TV;
			const { back, z } = bowl.rows[i]!;
			const y = bowl.anchors.y1 + back;
			return pos.y - ((pos.y - y) * pos.z) / (pos.z - z);
		};
		for (const file of BUILDINGS) {
			const bowl = await load(file);
			const all = nearRowsInView(TV, bowl);
			let had = 0;
			for (const foot of [6, 12, 18, 30]) {
				const n = nearRowsInView({ ...TV, foot }, bowl);
				assert.isAtLeast(n, Math.max(1, had), file);
				assert.isAtMost(n, all, file);
				had = n;
				if (n < all) {
					assert.isAtLeast(seatsAt(bowl, n - 1), COURT_H + foot, file);
				}
				if (n > 1) {
					assert.isBelow(seatsAt(bowl, n - 2), COURT_H + foot, file);
				}
			}
		}
	});

	test("the crowd's own in them, each in his seat, facing the floor", async () => {
		const bowl: Bowl = await load("bowl-garden");
		const looks = fanLooks(undefined, undefined, "7", undefined, false, 0.6);
		const crowd = seatCrowd(
			bowl,
			looks,
			{ n: looks.length } as FanPool,
			"7",
			false,
		);
		const people = nearRowPeople(bowl, looks, crowd, "7");
		assert.isAbove(people.length, 200);
		assert.strictEqual(new Set(people.map((p) => p.cell)).size, people.length);
		for (const p of people) {
			assert.isBelow(p.row!, bowl.rows.length);
			assert.isAtLeast(p.at.y, bowl.anchors.y1 - bowl.anchors.corner);
			assert.isAtLeast(p.rise, 0);
		}
		const front = people.filter(
			(p) => p.row === 0 && Math.abs(p.at.x - 47) < 40,
		);
		assert.isAbove(front.length, 25);
		assert.isTrue(front.every((p) => p.face.y < -0.9));
	});
});
