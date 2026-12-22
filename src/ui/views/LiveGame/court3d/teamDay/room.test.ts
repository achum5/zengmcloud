import { assert, describe, test } from "vitest";
import { bowlMatrix } from "../bowlData.ts";
import { makeCamera, type Rig } from "../camera.ts";
import { hideOf } from "../pressStage.ts";
import { lotsIn, parseRoom, type Room } from "./room.ts";
import { faceMatrix, GRAIN_ACROSS, paintGrain } from "./surfaces.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const ROOMS = [
	"bus",
	"draft",
	"gym",
	"gym-game",
	"hotel",
	"locker",
	"locker-old",
	"plane",
	"podium",
	"press",
	"roadgym",
	"training",
	"visitors",
	"warroom",
];
const roomOf = async (name: string): Promise<Room> => {
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	const raw: Uint8Array = zlib.gunzipSync(
		fs.readFileSync(`public/img/team-day/${name}.bin`),
	);
	return parseRoom(raw.slice().buffer as ArrayBuffer);
};
const placeOf = ({ pos, unit }: Room, i: number) =>
	[0, 1, 2].map((k) => pos[i * 4 + k]! * unit);

describe("a room's lots", () => {
	test("are all of it, each where it says", async () => {
		for (const name of ROOMS) {
			const room = await roomOf(name);
			let next = 0;
			let off = 0;
			for (const { first, count, box } of room.lots) {
				assert.strictEqual(first, next, name);
				assert.strictEqual(count % 3, 0, name);
				next += count;
				for (let i = first; i < first + count; i++) {
					const p = placeOf(room, room.index[i]!);
					off += p.some(
						(v, k) => v < box[k * 2]! - 1e-3 || v > box[k * 2 + 1]! + 1e-3,
					)
						? 1
						: 0;
				}
			}
			assert.strictEqual(next, room.index.length, name);
			assert.strictEqual(off, 0, name);
		}
	});

	test("nothing in the picture is left out, and much that isn't is", async () => {
		const room = await roomOf("plane");
		let drawn = 0;
		let all = 0;
		for (const [x, y, back] of [
			[10, 1, 6],
			[25, -2, 9],
			[40, 0, 14],
		] as const) {
			const cam = makeCamera({ x, y, width: 9, z: 3 }, 390, 220, {
				back: 0,
				high: 0,
				slide: 0,
				upright: false,
				at: { x: x + back, y: y / 2, z: 5 },
			} as Rig);
			const m = bowlMatrix(cam);
			const seen = new Uint8Array(room.index.length);
			for (const [first, count] of lotsIn(room.lots, m)) {
				seen.fill(1, first, first + count);
				drawn += count;
			}
			all += seen.length;
			let lost = 0;
			for (let i = 0; i < seen.length; i++) {
				if (seen[i]) {
					continue;
				}
				const [px, py, pz] = placeOf(room, room.index[i]!) as [
					number,
					number,
					number,
				];
				const c = [0, 1, 2, 3].map(
					(k) => m[k]! * px + m[4 + k]! * py + m[8 + k]! * pz + m[12 + k]!,
				);
				if (
					c[3]! > 0.1 &&
					[0, 1, 2].every((k) => Math.abs(c[k]!) < c[3]! * 0.999)
				) {
					lost += 1;
				}
			}
			assert.strictEqual(lost, 0, `${x}`);
		}
		assert.isBelow(drawn / all, 0.75);
	});
});

test("what is left out of the press room isn't drawn, all else is", async () => {
	const room = await roomOf("press");
	// (Nothing out of the picture: all of it before the camera.)
	const all = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
	const groupOf = (i: number) => (room.pos[room.index[i]! * 4 + 3]! >> 8) & 255;
	for (const hide of [0, hideOf("photo"), hideOf("podium"), hideOf(3)]) {
		const seen = new Uint8Array(room.index.length);
		for (const [first, count] of lotsIn(room.lots, all, hide)) {
			seen.fill(1, first, first + count);
		}
		for (let i = 0; i < seen.length; i++) {
			const g = groupOf(i);
			const out = g > 0 && ((hide >>> (g - 1)) & 1) === 1;
			assert.strictEqual(seen[i], out ? 0 : 1, `${i} of group ${g}`);
		}
	}
});

describe("what a room is made of", () => {
	test("every way out of its middle is on one side of the round of it", () => {
		const at = [3, -2, 5] as const;
		for (const way of [
			[1, 0.2, 0.3],
			[-1, 0.4, -0.2],
			[0.1, 1, 0.5],
			[0.3, -1, 0.2],
			[0.2, -0.3, 1],
			[0.1, 0.4, -1],
		]) {
			const on = [0, 1, 2, 3, 4, 5].filter((k) => {
				const m = faceMatrix(k, at);
				const p = way.map((v, i) => at[i]! + v * 10);
				const [x, y, , w] = [0, 1, 2, 3].map(
					(i) =>
						m[i]! * p[0]! + m[4 + i]! * p[1]! + m[8 + i]! * p[2]! + m[12 + i]!,
				) as [number, number, number, number];
				return w > 0 && Math.abs(x) <= w && Math.abs(y) <= w;
			});
			assert.lengthOf(on, 1, way.join(","));
		}
	});

	test("its grain is as light as it is dark, so nothing's color shifts", () => {
		const g = paintGrain();
		assert.lengthOf(g, GRAIN_ACROSS ** 2 * 4);
		for (const k of [0, 3]) {
			let sum = 0;
			for (let i = k; i < g.length; i += 4) {
				sum += g[i]!;
			}
			assert.closeTo(sum / GRAIN_ACROSS ** 2 / 255, 0.5, 0.06, `${k}`);
		}
	});
});
