import { assert, describe, test } from "vitest";
import { COURT_H, COURT_W } from "../../courtSpots.ts";
import { courtsideSeats, TABLE_Y } from "../arena.ts";
import { arenaSpecFor } from "../arenaSpec.ts";
import { SECOND_ROW_BOX } from "../farFloor.ts";
import { eyeOf, parseShine, SHINE_ROUGH, shineCopy } from "./shine.ts";
import {
	carriedOut,
	lotsInSight,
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

// Every point drawn of a set, where it is in the arena: what there is one
// of, and each of the things there are many of (a chair, a bottle) wherever
// one stands - its material, whose it is, how much it rings with a basket.
const drawn = (p: Props) => {
	const out: { x: number; y: number; z: number; m: number; g: number }[] = [];
	const at = (i: number) =>
		[0, 1, 2].map((k) => p.pos[i * 4 + k]! * p.unit) as [
			number,
			number,
			number,
		];
	const only = (from: number, n: number) => [
		...new Set(p.index.subarray(from, from + n)),
	];
	const add = (i: number) => {
		const [x, y, z] = at(i);
		out.push({ x, y, z, m: p.mat[i * 4]!, g: p.mat[i * 4 + 1]! });
	};
	only(0, p.solid).forEach(add);
	only(p.solid, p.clear).forEach(add);
	const any = PROP_MATERIALS.indexOf("any");
	const dv = new DataView(p.copies.buffer);
	for (const { levels, lots } of p.things) {
		const points = only(levels[0]!.first, levels[0]!.n);
		for (const { from, many, box } of lots) {
			for (let c = from; c < from + many; c++) {
				const o = c * 12;
				const [x0, y0, z0] = [0, 2, 4].map(
					(b) => dv.getInt16(o + b, true) * p.unit,
				) as [number, number, number];
				const fx = dv.getInt8(o + 6) / 127;
				const fy = dv.getInt8(o + 7) / 127;
				assert.closeTo(Math.hypot(fx, fy), 1, 0.02);
				assert.isAbove(dv.getUint8(o + 10), 0);
				for (const i of points) {
					const [px, py, pz] = at(i);
					const m = p.mat[i * 4]!;
					const x = x0 + px * fy + py * fx;
					const y = y0 + py * fy - px * fx;
					const z = z0 + pz;
					// (In the box of its lot: drawn wherever it is in sight.)
					for (const [k, v] of [x, y, z].entries()) {
						if (v < box[k]! - 0.01 || v > box[k + 3]! + 0.01) {
							assert.fail(`out of its lot's box: ${x}, ${y}, ${z}`);
						}
					}
					out.push({
						x,
						y,
						z,
						m: m === any ? dv.getUint8(o + 9) : m,
						g: dv.getUint8(o + 8),
					});
				}
			}
		}
	}
	return out;
};

// How many there are of each of the things there are many of.
const standing = (p: Props) =>
	p.things.map(({ lots }) => lots.reduce((sum, lot) => sum + lot.many, 0));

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

	test("the left one, its glass's face 4 ft in from the baseline, the right its mirror", async () => {
		const p = await load();
		assert.isTrue(p.pair);
		assert.strictEqual(p.things.length, 0);
		const glass = PROP_MATERIALS.indexOf("glass");
		let faces = 0;
		for (const { x, m, g } of drawn(p)) {
			assert.strictEqual(g, 1);
			assert.isBelow(x, 7);
			if (m === glass) {
				assert.isAtLeast(x, 3.9);
				assert.isAtMost(x, 4.05);
				faces += 1;
			}
		}
		assert.isAbove(faces, 0);
	});

	test("each point facing out into the world", async () => {
		const p = await load();
		// (The front of the glass faces the court - the way each faces is
		// folded onto a square in the point's fourth number.)
		const front = [];
		for (let i = 0; i < p.points; i++) {
			if (
				p.mat[i * 4] === PROP_MATERIALS.indexOf("glass") &&
				p.pos[i * 4]! * p.unit > 3.99
			) {
				front.push((p.pos[i * 4 + 3]! << 24) >> 24);
			}
		}
		assert.include(front, 127);
	});
});

describe("how much of the card the things on the floor take", () => {
	test("a chair, a bottle, a laptop kept once, however many there are", async () => {
		let points = 0;
		for (const name of ["props", "sideline", "courtside", "extras"]) {
			points += (await load(name)).points;
		}
		assert.isBelow(points, 20_000);
		const seats = await load("courtside");
		assert.isAbove(standing(seats)[0]!, 150);
	});
});

describe("a chair as far off as a phone's picture has it", () => {
	test("made again in under half the faces, the logo still on its back", async () => {
		const crest = PROP_MATERIALS.indexOf("crest");
		for (const [name, level] of [
			["courtside", 1],
			["sideline", 2],
		] as const) {
			const p = await load(name);
			const { levels } = p.things[0]!;
			const { first, n } = levels[level]!;
			assert.isAtMost(n / 3, 60);
			assert.isBelow(n, levels[0]!.n / 2);
			let logo = 0;
			for (let k = first; k < first + n; k++) {
				logo += p.mat[p.index[k]! * 4] === crest ? 1 : 0;
			}
			assert.strictEqual(logo / 3, 4);
		}
	});
});

describe("the scorer's table and the benches built in Blender", () => {
	test("the second row's counter, step and what is on it: all of it or none, by the building", async () => {
		// (All of it in sight, as fine as built.)
		const m = downFrom(COURT_W / 2, COURT_H / 2, 1000);
		const [x0, y0, , x1, y1] = SECOND_ROW_BOX;
		for (const name of ["sideline", "extras"]) {
			const p = await load(name);
			const count = (box?: ArrayLike<number>) => {
				const without = box && [box];
				const out: number[] = [];
				let sum = 0;
				const k = piecesInSight(p.pieces, m, 1e5, out, without);
				for (let i = 0; i < k; i++) {
					sum += out[i * 2 + 1]!;
				}
				for (const thing of p.things) {
					const k = lotsInSight(thing, p.pieces.off, m, 1e5, out, without);
					for (let i = 0; i < k; i++) {
						sum += out[i * 3 + 1]! * thing.levels[0]!.n;
					}
				}
				return sum;
			};
			// The corners of every face there: one drawn face by face.
			let there = 0;
			const inIt = (x: number, y: number) =>
				x > x0 && x < x1 && y > y0 && y < y1;
			for (let i = 0; i < p.pieces.at[p.pieces.n]!; i++) {
				const o = p.index[i]! * 4;
				there += inIt(p.pos[o]! * p.unit, p.pos[o + 1]! * p.unit) ? 1 : 0;
			}
			const dv = new DataView(p.copies.buffer);
			for (const { levels, lots } of p.things) {
				for (const { from, many } of lots) {
					for (let c = from; c < from + many; c++) {
						const [x, y] = [0, 2].map(
							(b) => dv.getInt16(c * 12 + b, true) * p.unit,
						);
						there += inIt(x!, y!) ? levels[0]!.n : 0;
					}
				}
			}
			assert.isAbove(there, 0, name);
			assert.strictEqual(count() - count(SECOND_ROW_BOX), there, name);
		}
	});

	test("along the far sideline where the game has them, still, nothing see-through", async () => {
		const p = await load("sideline");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const screen = PROP_MATERIALS.indexOf("screen");
		const face: [number, number][] = [];
		for (const { x, y, z, m, g } of drawn(p)) {
			assert.include([0, x < COURT_W / 2 ? 1 : 2], g);
			assert.isAtLeast(x, -6);
			assert.isAtMost(x, COURT_W + 6);
			assert.isAtMost(y, TABLE_Y + 0.1);
			// (The ends of the chairs' slanted legs just into the floor.)
			assert.isAtLeast(z, -0.03);
			if (m === screen) {
				// (Its lit face just proud of the table's front.)
				assert.closeTo(y, TABLE_Y, 0.05);
				face.push([x, z]);
			}
		}
		// (A chair at each seat of both benches.)
		assert.deepEqual(standing(p), [30]);
		// (One face, from corner to corner.)
		const ends = [0, 1].map((k) => {
			const all = face.map((at) => at[k]!);
			return [Math.min(...all), Math.max(...all)];
		});
		assert.lengthOf(
			face.filter((at) => at.every((v, k) => ends[k]!.includes(v))),
			4,
		);
	});

	// (A face running on past a camera down among them came out in front of
	// everybody - see propsPieces.mjs FACE.)
	test("no face of any of them too long to run on past a camera", async () => {
		for (const name of ["props", "sideline", "courtside", "extras"]) {
			const p = await load(name);
			const last = p.pieces.at[p.pieces.n]!;
			for (let k = 0; k < last; k += 3) {
				const at = [0, 1, 2].map((j) =>
					[0, 1, 2].map((c) => p.pos[p.index[k + j]! * 4 + c]! * p.unit),
				);
				for (let j = 0; j < 3; j++) {
					const a = at[j]!;
					const b = at[(j + 1) % 3]!;
					assert.isAtMost(
						Math.hypot(a[0]! - b[0]!, a[1]! - b[1]!, a[2]! - b[2]!),
						12.05,
					);
				}
			}
		}
	});
});

describe("chairs carried out for a huddle", () => {
	test("five more of the bench's own, each where it is set down and faced", async () => {
		const p = await load("sideline");
		const at = [0, 1, 2, 3, 4].map((k) => ({
			x: 70 + k * 2.8,
			y: 1 + k * 0.1,
			z: 0,
			yaw: Math.PI / 2 + (2 - k) * 0.3,
			team: 1 as const,
		}));
		const { copies, thing } = carriedOut(p, at)!;
		const dv = new DataView(copies.buffer);
		assert.strictEqual(copies.length, at.length * 12);
		for (const [k, c] of at.entries()) {
			assert.closeTo(dv.getInt16(k * 12, true) * p.unit, c.x, 0.01);
			assert.closeTo(dv.getInt16(k * 12 + 2, true) * p.unit, c.y, 0.01);
			const way = Math.atan2(dv.getInt8(k * 12 + 7), dv.getInt8(k * 12 + 6));
			assert.closeTo(way, c.yaw, 0.02);
			assert.strictEqual(copies[k * 12 + 8], 2);
			// (Of the same stuff, on the floor, in the same light.)
			assert.strictEqual(dv.getInt16(k * 12 + 4, true), 0);
			assert.strictEqual(copies[k * 12 + 9], p.copies[9]);
			assert.strictEqual(copies[k * 12 + 10], p.copies[10]);
		}
		const { box, many } = thing.lots[0]!;
		assert.strictEqual(many, 5);
		assert.isBelow(box[0]!, 69);
		assert.isAbove(box[3]!, 82);
		assert.isAbove(box[5]!, 2.5);
		assert.strictEqual(carriedOut(p, []), undefined);
		// (Both teams' out at once: each seen, or not, on its own.)
		const both = carriedOut(p, [
			...at,
			...at.map((c) => ({ ...c, x: 94 - c.x, team: 0 as const })),
		])!;
		assert.deepEqual(
			both.thing.lots.map((l) => [l.from, l.many]),
			[
				[0, 5],
				[5, 5],
			],
		);
	});
});

describe("the seats on the floor built in Blender", () => {
	test("a chair at every seat the game sits someone in, none in the wall or the basket's base", async () => {
		const p = await load("courtside");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const pad = PROP_MATERIALS.indexOf("pad");
		const trim = PROP_MATERIALS.indexOf("trim");
		const tops: { x: number; y: number; z: number; mat: number }[] = [];
		for (const q of drawn(p)) {
			const { m, g } = q;
			// (The staff's chairs say whose they are, for their color; the
			// others are nobody's.)
			if (m === trim || m === pad) {
				assert.strictEqual(g > 0, m === trim);
			}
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
		assert.isAbove(p.things.length, 0);
		assert.strictEqual(p.clear, 0);
		const trim = PROP_MATERIALS.indexOf("trim");
		const cooler = PROP_MATERIALS.indexOf("cooler");
		const towel = PROP_MATERIALS.indexOf("towel");
		const coolers = [0, 0];
		const towels = [0, 0];
		for (const i of p.index) {
			assert.isBelow(i, p.points);
		}
		for (const { x, y, z, m, g } of drawn(p)) {
			assert.isBelow(m, PROP_MATERIALS.length);
			// (A bench's say whose they are, for its color.)
			assert.include([0, x < COURT_W / 2 ? 1 : 2], g);
			if (m === trim) {
				assert.isAbove(g, 0);
			}
			// (All of it off the court: behind the table's face, at the
			// benches or past their ends, inside the boards round the floor.)
			assert.isAtMost(y, TABLE_Y + 0.05);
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

describe("what the shiny things shine with", () => {
	test("a copy of the building for each roughness, each half the last", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		const buf: Uint8Array = fs.readFileSync("public/img/arena/shine.bin");
		const shine = parseShine(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		assert.strictEqual(shine.copies.length, SHINE_ROUGH.length);
		for (const [k, px] of shine.copies.entries()) {
			assert.strictEqual(px.length, (shine.across >> k) ** 2 * 2);
		}
		assert.isAbove(shine.brightest, 0);
		assert.strictEqual(shineCopy(0), 0);
		assert.closeTo(shineCopy(SHINE_ROUGH[2]!), 2, 1e-9);
		assert.strictEqual(shineCopy(1), SHINE_ROUGH.length - 1);
	});

	test("the camera's own place read back out of what it sees by", () => {
		// (Looking down +y from (10, -20, 6), a plain perspective, columns
		// first.)
		const [ex, ey, ez] = [10, -20, 6];
		const m = new Float32Array(16);
		const row = (r: number, a: number, b: number, c: number, d: number) => {
			m[r] = a;
			m[4 + r] = b;
			m[8 + r] = c;
			m[12 + r] = d;
		};
		row(0, 1.5, 0, 0, -1.5 * ex);
		row(1, 0, 0, 2, -2 * ez);
		row(2, 0, 1.01, 0, -1.01 * ey - 1);
		row(3, 0, 1, 0, -ey);
		const eye = new Float32Array(3);
		eyeOf(m, eye);
		assert.closeTo(eye[0]!, ex, 1e-3);
		assert.closeTo(eye[1]!, ey, 1e-3);
		assert.closeTo(eye[2]!, ez, 1e-3);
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
			const { n, off, boxes, at } = p.pieces;
			assert.isAbove(n, 0);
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
			const { n, at, off } = p.pieces;
			const drawn = (m: Float32Array, H = 700) => {
				const out: number[] = [];
				const runs = piecesInSight(p.pieces, m, H, out);
				let sum = 0;
				for (let k = 0; k < runs; k++) {
					sum += out[k * 2 + 1]!;
				}
				return sum;
			};
			// (All of it in sight: small, and big.)
			const over = downFrom(COURT_W / 2, COURT_H / 2, 1000);
			assert.strictEqual(
				drawn(over),
				at[off.length * n]! - at[(off.length - 1) * n]!,
			);
			assert.strictEqual(drawn(over, 1e5), at[n]!);
			assert.strictEqual(drawn(downFrom(5000, 0, 100)), 0);
		});
		test(`${name}: what there are many of the same, a lot at a time`, async () => {
			const p = await load(name);
			for (const [i, thing] of p.things.entries()) {
				const seen = (m: Float32Array, H = 700) => {
					const out: number[] = [];
					const runs = lotsInSight(thing, p.pieces.off, m, H, out);
					let many = 0;
					const levels = new Set<number>();
					for (let k = 0; k < runs; k++) {
						many += out[k * 3 + 1]!;
						levels.add(out[k * 3 + 2]!);
					}
					return { runs, many, levels: [...levels] };
				};
				const { levels } = thing;
				for (const [l, { n }] of levels.entries()) {
					assert.isAtMost(n, levels[Math.max(0, l - 1)]!.n);
				}
				const over = downFrom(COURT_W / 2, COURT_H / 2, 1000);
				// (All of them, at once.)
				const all = { runs: 1, many: standing(p)[i]! };
				assert.deepEqual(seen(over), { ...all, levels: [levels.length - 1] });
				assert.deepEqual(seen(over, 1e5), { ...all, levels: [0] });
				assert.strictEqual(seen(downFrom(5000, 0, 100)).runs, 0);
			}
		});
	}
});
