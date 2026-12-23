import { assert, beforeAll, describe, test } from "vitest";
import { BODIES, COLORS, FRAMES, HEADS } from "../courtsidePeople.ts";
import { type PeopleFile, peopleSteps } from "./courtsidePeople.ts";
import { AXES, N_OUT, outOf, WAYS } from "./peoplePictures.ts";

const read = async (name: string) => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const zlib = await import(/* @vite-ignore */ "node:zlib" as string);
	const b: Uint8Array = zlib.gunzipSync(
		fs.readFileSync(`public/img/arena/${name}`),
	);
	return b.buffer.slice(
		b.byteOffset,
		b.byteOffset + b.byteLength,
	) as ArrayBuffer;
};
const made = (steps: ReturnType<typeof peopleSteps>): PeopleFile => {
	for (;;) {
		const r = steps.next();
		if (r.done) {
			return r.value;
		}
	}
};

describe("the people courtside's files", () => {
	let base: PeopleFile;
	let fine: PeopleFile;
	beforeAll(async () => {
		const b = await read("courtside-people.bin");
		base = made(peopleSteps(b));
		fine = made(peopleSteps(b, await read("courtside-people-fine.bin")));
	});
	const heightsOf = (f: PeopleFile, body: number, pose: string) => {
		const m = f.models[body]!;
		const p = FRAMES.indexOf(pose as (typeof FRAMES)[number]);
		return Array.from(
			{ length: m.n },
			(_, j) => f.at[(m.start + p * m.n + j) * 4 + 2]! * f.meta.unit,
		);
	};

	test("everybody there, each level coarser than the one before, no face of points there are none of", () => {
		for (const f of [base, fine]) {
			assert.strictEqual(f.models.length, BODIES.length + HEADS.length);
			for (const [k, m] of f.models.entries()) {
				let was = Infinity;
				for (const l of m.levels) {
					assert.isAbove(l.n, 0);
					assert.isBelow(l.n, was);
					was = l.n;
					let least = Infinity;
					let most = 0;
					for (let i = l.first; i < l.first + l.n; i++) {
						least = Math.min(least, f.index[i]!);
						most = Math.max(most, f.index[i]!);
					}
					assert.isAtLeast(least, m.first, `model ${k}`);
					assert.isBelow(most, m.first + m.n, `model ${k}`);
				}
			}
		}
	});

	test("what of them is under them in their seats last of each level, none of a head's", () => {
		const legs = [COLORS.indexOf("pants"), COLORS.indexOf("shoes")];
		const sat = FRAMES.indexOf("sat");
		for (const f of [base, fine]) {
			for (const [k, m] of f.models.entries()) {
				for (const l of m.levels) {
					const upper = l.first + l.n - l.legs;
					if (k >= BODIES.length) {
						assert.strictEqual(l.legs, 0);
						continue;
					}
					assert.isAbove(l.legs, l.n / 5);
					assert.isBelow(l.legs, l.n * 0.7);
					for (let i = l.first; i < l.first + l.n; i += 3) {
						const face = [0, 1, 2].map((j) => f.index[i + j]!);
						const his =
							face.some((v) => legs.includes(f.aux[v * 4]! & 15)) ||
							face.every(
								(v) =>
									f.at[(m.start + sat * m.n + v - m.first) * 4 + 2]! *
										f.meta.unit <
									1.25,
							);
						assert.strictEqual(his, i >= upper);
					}
				}
			}
		}
	});

	test("a phone short of room: few faces, little of its card", () => {
		assert.isAtMost(base.at.byteLength, 1.7e6);
		for (const [k, m] of base.models.entries()) {
			const body = k < BODIES.length;
			assert.isAtMost(m.levels[1]!.n / 3, body ? 345 : 165);
			assert.isAtMost(m.levels[2]!.n / 3, body ? 145 : 65);
		}
	});

	test("on the floor, on his feet and in his seat; his head on his neck", () => {
		for (let k = 0; k < BODIES.length; k++) {
			const up = heightsOf(fine, k, "up");
			const sat = heightsOf(fine, k, "sat");
			for (const z of [up, sat]) {
				assert.closeTo(Math.min(...z), 0, 0.12, BODIES[k]);
			}
			// (How far up he is taken to come, where it is asked if he is in the
			// picture: all of him there is.)
			for (const [pose, z] of [
				["up", up],
				["sat", sat],
			] as const) {
				for (const file of [base, fine]) {
					assert.isAtLeast(
						file.models[k]!.up[FRAMES.indexOf(pose)]! + 0.05,
						Math.max(...z),
						BODIES[k],
					);
				}
			}
			// (To his shoulders and his neck: his head is apart.)
			assert.isAbove(Math.max(...up), 3.9);
			assert.isBelow(Math.max(...sat), Math.max(...up) - 0.8);
			const neck = base.necks[k]!;
			const z = neck[FRAMES.indexOf("up") * 7 + 2]!;
			assert.isAbove(z, Math.max(...up) - 0.3);
			assert.isBelow(z, base.models[k]!.tall + 0.1);
			for (let p = 0; p < FRAMES.length; p++) {
				const q = neck.subarray(p * 7 + 3, p * 7 + 7);
				assert.closeTo(Math.hypot(...q), 1, 1e-4);
				// (The right way up, near enough, looking ahead.)
				assert.isAbove(1 - 2 * (q[0]! ** 2 + q[1]! ** 2), 0.4);
				assert.isAbove(1 - 2 * (q[1]! ** 2 + q[2]! ** 2), 0.3);
			}
		}
	});

	test("the finer ones the same people: the first points where they were", () => {
		for (const [k, m] of base.models.entries()) {
			const f = fine.models[k]!;
			assert.isAbove(f.n, m.n);
			const poses = k < BODIES.length ? FRAMES.length : 1;
			for (let p = 0; p < poses; p += 5) {
				for (let j = 0; j < m.n; j += 7) {
					for (let c = 0; c < 3; c++) {
						assert.strictEqual(
							fine.at[(f.start + p * f.n + j) * 4 + c],
							base.at[(m.start + p * m.n + j) * 4 + c],
						);
					}
				}
			}
		}
	});

	test("all of each of them in the picture taken of him, from every way (see peoplePictures.ts)", () => {
		for (const [k, m] of base.models.entries()) {
			for (
				let pose = 0;
				pose < (k < BODIES.length ? FRAMES.length : 1);
				pose++
			) {
				const from = (m.start + pose * m.n) * 4;
				for (let w = 0; w < WAYS; w++) {
					const [left, right, down, up] = outOf(m.out, pose * 2 * N_OUT, w);
					const [ax, ay, az, bx, by, bz] = AXES.subarray(w * 9, w * 9 + 6);
					let [x0, x1, y0, y1] = [Infinity, -Infinity, Infinity, -Infinity];
					for (let i = from; i < from + m.n * 4; i += 4) {
						const x = base.at[i]!;
						const y = -base.at[i + 1]!;
						const z = base.at[i + 2]!;
						const a = x * ax! + y * ay! + z * az!;
						const b = x * bx! + y * by! + z * bz!;
						x0 = Math.min(x0, a);
						x1 = Math.max(x1, a);
						y0 = Math.min(y0, b);
						y1 = Math.max(y1, b);
					}
					// (Up to one of the file's own numbers.)
					assert.closeTo(left, x0, 1.01);
					assert.closeTo(right, x1, 1.01);
					assert.closeTo(down, y0, 1.01);
					assert.closeTo(up, y1, 1.01);
				}
			}
		}
	});
});
