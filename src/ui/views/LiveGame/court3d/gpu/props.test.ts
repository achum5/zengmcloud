import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W } from "../../courtSpots.ts";
import { courtsideSeats, TABLE_Y } from "../arena.ts";
import { arenaSpecFor } from "../arenaSpec.ts";
import {
	parseProps,
	piecesInSight,
	PROP_MATERIALS,
	type Props,
} from "./props.ts";

// A set as props.py exports it.
const load = async (name = "props"): Promise<Props> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${name}.bin`);
	return parseProps(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("the baskets built in Blender", () => {
	test("read as the card draws them", async () => {
		const p = await load();
		assert.isAbove(p.points, 0);
		assert.isAbove(p.solid, 0);
		assert.isAbove(p.clear, 0);
		assert.strictEqual(p.solid % 3, 0);
		assert.strictEqual(p.clear % 3, 0);
		assert.isAbove(p.brightest, 0);
		for (const i of p.index) {
			assert.isBelow(i, p.points);
		}
		const glass = PROP_MATERIALS.indexOf("glass");
		for (let k = 0; k < p.solid + p.clear; k++) {
			const m = p.mat[p.index[k]! * 4]!;
			assert.isBelow(m, PROP_MATERIALS.length);
			// (The glass last, by itself, drawn over what is behind it.)
			assert.strictEqual(m === glass, k >= p.solid, `point ${k}`);
		}
	});

	test("one at each end, the glass's face 4 ft in from the baseline", async () => {
		const p = await load();
		const count = [0, 0];
		for (let i = 0; i < p.points; i++) {
			const x = p.pos[i * 4]! * p.unit;
			const side = p.mat[i * 4 + 1]! - 1;
			assert.include([0, 1], side);
			assert.strictEqual(side, x < COURT_W / 2 ? 0 : 1);
			count[side]! += 1;
		}
		// (Mirrors of each other, but for where their light is cut apart.)
		assert.closeTo(count[0]!, count[1]!, count[1]! * 0.02);
		const glass = PROP_MATERIALS.indexOf("glass");
		let faces = 0;
		for (let i = 0; i < p.points; i++) {
			if (p.mat[i * 4] === glass) {
				const x = p.pos[i * 4]! * p.unit;
				const d = x < COURT_W / 2 ? x : COURT_W - x;
				assert.isAtLeast(d, 3.9);
				assert.isAtMost(d, 4.05);
				faces += 1;
			}
		}
		assert.isAbove(faces, 0);
	});
});

describe("the scorer's table and the benches built in Blender", () => {
	test("along the far sideline where the game has them, still, nothing see-through", async () => {
		const p = await load("sideline");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const screen = PROP_MATERIALS.indexOf("screen");
		const trim = PROP_MATERIALS.indexOf("trim");
		let face = 0;
		for (let i = 0; i < p.points; i++) {
			const x = p.pos[i * 4]! * p.unit;
			const y = p.pos[i * 4 + 1]! * p.unit;
			const z = p.pos[i * 4 + 2]! * p.unit;
			// (Nothing of it rings with a basket: the chairs say only whose
			// bench they are, for its color.)
			const g = p.mat[i * 4 + 1]!;
			assert.include([0, x < COURT_W / 2 ? 1 : 2], g);
			assert.strictEqual(p.mat[i * 4 + 2], 0);
			assert.strictEqual(p.mat[i * 4 + 3], 0);
			if (p.mat[i * 4] === trim) {
				assert.isAbove(g, 0);
			}
			assert.isAtLeast(x, -6);
			assert.isAtMost(x, COURT_W + 6);
			assert.isAtMost(y, TABLE_Y + 0.1);
			// (The ends of the chairs' slanted legs just into the floor.)
			assert.isAtLeast(z, -0.03);
			if (p.mat[i * 4] === screen) {
				// (Its lit face just proud of the table's front.)
				assert.closeTo(y, TABLE_Y, 0.05);
				face += 1;
			}
		}
		assert.strictEqual(face, 4);
	});
});

describe("the seats on the floor built in Blender", () => {
	test("a chair at every seat the game sits someone in, none in the wall or the basket's base", async () => {
		const p = await load("courtside");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const pad = PROP_MATERIALS.indexOf("pad");
		const trim = PROP_MATERIALS.indexOf("trim");
		const at = (i: number) => ({
			x: p.pos[i * 4]! * p.unit,
			y: p.pos[i * 4 + 1]! * p.unit,
			z: p.pos[i * 4 + 2]! * p.unit,
		});
		const tops: { x: number; y: number; z: number; mat: number }[] = [];
		for (let i = 0; i < p.points; i++) {
			const q = at(i);
			const m = p.mat[i * 4]!;
			// (The staff's chairs say whose they are, for their color; the
			// others are nobody's.)
			if (m === trim || m === pad) {
				assert.strictEqual(p.mat[i * 4 + 1]! > 0, m === trim, `point ${i}`);
			}
			assert.strictEqual(p.mat[i * 4 + 2], 0);
			assert.strictEqual(p.mat[i * 4 + 3], 0);
			assert.isAtLeast(q.x, -13);
			assert.isAtMost(q.x, COURT_W + 13);
			assert.isAtLeast(q.y, -12);
			assert.isAtLeast(q.z, -0.03);
			const d = Math.min(q.x, COURT_W - q.x);
			assert.isFalse(
				d > -11.6 && d < -5 && Math.abs(q.y - 25) < 2.7 && q.z < 3,
				`in a basket's base at ${q.x}, ${q.y}, ${q.z}`,
			);
			if (m === pad || m === trim) {
				tops.push({ ...q, mat: m });
			}
		}
		const { seats } = courtsideSeats(arenaSpecFor(undefined).courtside);
		assert.isAbove(seats.length, 80);
		// (All along the near sideline too, facing the benches.)
		const near = seats.filter((s) => s.near);
		assert.isAbove(near.length, 60);
		for (const s of near) {
			assert.isAbove(s.at.y, COURT_H + 4);
			assert.strictEqual(s.face.y, -1);
		}
		for (const s of seats) {
			const seat = tops.filter(
				(q) =>
					Math.hypot(q.x - s.at.x, q.y - s.at.y) < 1.1 &&
					q.z > s.at.z + 1.2 &&
					q.z < s.at.z + 1.5,
			);
			assert.isAbove(seat.length, 0, `no chair at ${s.at.x}, ${s.at.y}`);
			for (const q of seat) {
				assert.strictEqual(q.mat, s.staff === undefined ? pad : trim);
			}
		}
	});

	test("the photographers' boxes taped out on the floor behind each baseline", async () => {
		const p = await load("courtside");
		const tape = PROP_MATERIALS.indexOf("tape");
		// (Each end's two boxes, either side of the basket: their tape flat
		// on the floor, 1.2 to 6.8 ft back from the baseline.)
		const boxes = [0, 1].flatMap((end) =>
			[2.6, COURT_H - 14.4].map((y0) => ({ end, y0, y1: y0 + 11.8, n: 0 })),
		);
		for (let i = 0; i < p.points; i++) {
			if (p.mat[i * 4] !== tape) {
				continue;
			}
			const x = p.pos[i * 4]! * p.unit;
			const y = p.pos[i * 4 + 1]! * p.unit;
			const z = p.pos[i * 4 + 2]! * p.unit;
			assert.isAtMost(z, 0.02);
			const end = x < COURT_W / 2 ? 0 : 1;
			const d = end === 0 ? -x : x - COURT_W;
			assert.isAtLeast(d, 1.2 - 0.01);
			assert.isAtMost(d, 6.8 + 0.01);
			const box = boxes.find(
				(b) => b.end === end && y >= b.y0 - 0.01 && y <= b.y1 + 0.01,
			);
			assert.isDefined(box, `tape at ${x}, ${y}`);
			box!.n++;
		}
		for (const b of boxes) {
			assert.isAbove(b.n, 0);
		}
	});
});

describe("what is on the table and round the benches built in Blender", () => {
	test("behind the table's face and the benches, still, each bench's own in its team's color", async () => {
		const p = await load("extras");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const trim = PROP_MATERIALS.indexOf("trim");
		const cooler = PROP_MATERIALS.indexOf("cooler");
		const towel = PROP_MATERIALS.indexOf("towel");
		const coolers = [0, 0];
		const towels = [0, 0];
		for (const i of p.index) {
			assert.isBelow(i, p.points);
		}
		for (let i = 0; i < p.points; i++) {
			const x = p.pos[i * 4]! * p.unit;
			const y = p.pos[i * 4 + 1]! * p.unit;
			const z = p.pos[i * 4 + 2]! * p.unit;
			const m = p.mat[i * 4]!;
			const g = p.mat[i * 4 + 1]!;
			assert.isBelow(m, PROP_MATERIALS.length);
			// (Nothing of it rings with a basket: a bench's say only whose
			// they are, for its color.)
			assert.include([0, x < COURT_W / 2 ? 1 : 2], g, `point ${i}`);
			assert.strictEqual(p.mat[i * 4 + 2], 0);
			assert.strictEqual(p.mat[i * 4 + 3], 0);
			if (m === trim) {
				assert.isAbove(g, 0, `point ${i}`);
			}
			// (All of it off the court: behind the table's face, at the
			// benches or past their ends, inside the boards round the floor.)
			assert.isAtMost(y, TABLE_Y + 0.05, `point ${i}`);
			assert.isAtLeast(y, -12);
			assert.isAtLeast(x, -12);
			assert.isAtMost(x, COURT_W + 12);
			assert.isAtLeast(z, -0.03);
			const side = x < COURT_W / 2 ? 0 : 1;
			if (m === cooler) {
				coolers[side]! += 1;
			}
			if (m === towel) {
				towels[side]! += 1;
			}
		}
		// (Each bench its coolers and its towels.)
		for (const side of [0, 1]) {
			assert.isAbove(coolers[side]!, 100);
			assert.isAbove(towels[side]!, 100);
		}
	});
});

// A camera `far` over the floor's middle looking down on it, `H` px tall: a
// matrix, column by column, as the card has it (its clip z left at 0).
const downFrom = (x: number, y: number, far: number) =>
	// prettier-ignore
	Float32Array.from([
		2, 0, 0, 0,
		0, 2, 0, 0,
		0, 0, 0, -1,
		-2 * x, -2 * y, 0, far,
	]);

describe("each set cut into pieces", () => {
	for (const name of ["props", "sideline", "courtside", "extras"]) {
		test(`${name}: every face in one piece, fewer each level, in its box`, async () => {
			const p = await load(name);
			const { n, off, boxes, at } = p.pieces!;
			assert.isAbove(n, 1);
			assert.strictEqual(off[0], 0);
			assert.strictEqual(at.at(-1), p.solid);
			let last = Infinity;
			let out = 0;
			for (const l of off.keys()) {
				const faces = (at[(l + 1) * n]! - at[l * n]!) / 3;
				assert.isBelow(faces, last);
				last = faces;
				for (const [i, box] of boxes.entries()) {
					for (let k = at[l * n + i]!; k < at[l * n + i + 1]!; k++) {
						for (let c = 0; c < 3; c++) {
							const v = p.pos[p.index[k]! * 4 + c]! * p.unit;
							out += v < box[c]! || v > box[c + 3]! ? 1 : 0;
						}
					}
				}
			}
			assert.strictEqual(out, 0);
		});
		test(`${name}: from up close as built, from far off fewer, looking away none`, async () => {
			const p = await load(name);
			const { n, at } = p.pieces!;
			const drawn = (m: Float32Array, H = 700) => {
				const out: number[] = [];
				const runs = piecesInSight(p.pieces!, m, H, out);
				let sum = 0;
				for (let k = 0; k < runs; k++) {
					sum += out[k * 2 + 1]!;
				}
				return sum;
			};
			// (All of it in sight: small, and big.)
			const over = downFrom(COURT_W / 2, COURT_H / 2, 1000);
			assert.strictEqual(drawn(over), at[3 * n]! - at[2 * n]!);
			assert.strictEqual(drawn(over, 1e5), at[n]!);
			assert.strictEqual(drawn(downFrom(5000, 0, 100)), 0);
		});
	}
});
