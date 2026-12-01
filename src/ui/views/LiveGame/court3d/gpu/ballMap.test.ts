import { assert, describe, test } from "vitest";
import {
	BALL_ERAS,
	CHANNEL,
	channelDistance,
	channelFor,
	LEATHER,
	leatherFor,
} from "../gameBall.ts";
import { BALL_MAP_N, parseBallMap, unfilter } from "./ballMap.ts";

// The ball's radius (mm): a size 7, 29.5 inches round (see ball.py).
const R_MM = (29.5 * 25.4) / (2 * Math.PI);

// A cube face's direction out for its (sc, tc) from -1 to 1, as the
// graphics card reads a cube (+x, -x, +y, -y, +z, -z).
const faceDir = (f: number, sc: number, tc: number): number[] => {
	const d = [
		[1, -tc, -sc],
		[-1, -tc, sc],
		[sc, 1, tc],
		[sc, -1, -tc],
		[sc, -tc, 1],
		[-sc, -tc, -1],
	][f]!;
	const l = Math.hypot(d[0]!, d[1]!, d[2]!);
	return d.map((x) => x / l);
};

describe("the ball built in Blender", () => {
	test("rows filtered as a PNG's come back as they were", () => {
		const rows = 3;
		const w = 8;
		const was = Uint8Array.from({ length: rows * w }, (_, i) => (i * 37) % 251);
		// Each row filtered a different way (none, left, up, average, Paeth).
		const kinds = [1, 3, 4];
		const raw = new Uint8Array(rows * (w + 1));
		for (let y = 0; y < rows; y++) {
			raw[y * (w + 1)] = kinds[y]!;
			for (let i = 0; i < w; i++) {
				const a = i >= 4 ? was[y * w + i - 4]! : 0;
				const b = y > 0 ? was[(y - 1) * w + i]! : 0;
				const c = y > 0 && i >= 4 ? was[(y - 1) * w + i - 4]! : 0;
				const k = kinds[y];
				let pred = 0;
				if (k === 1) {
					pred = a;
				} else if (k === 3) {
					pred = (a + b) >> 1;
				} else if (k === 4) {
					const p = a + b - c;
					const pa = Math.abs(p - a);
					const pb = Math.abs(p - b);
					const pc = Math.abs(p - c);
					pred = pa <= pb && pa <= pc ? a : pb <= pc ? b : c;
				}
				raw[y * (w + 1) + 1 + i] = (was[y * w + i]! - pred) & 0xff;
			}
		}
		assert.deepEqual([...unfilter(raw, rows, w)], [...was]);
	});

	// The file the game fetches: its channels where the game's ball has
	// them, read the way the card reads a cube - rubber down a channel's
	// middle, the panels' leather well away from them, flat there.
	test("its channels lie where the game ball's do, as the card reads it", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		const buf: Uint8Array = fs.readFileSync("public/img/ball/ball.bin");
		const faces = await parseBallMap(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		const N = BALL_MAP_N;
		assert.strictEqual(faces.length, 6 * N * N * 4);
		let rubber = 0;
		let leather = 0;
		for (let f = 0; f < 6; f++) {
			for (let t = 3; t < N; t += 7) {
				for (let s = 5; s < N; s += 7) {
					const d = faceDir(
						f,
						((s + 0.5) / N) * 2 - 1,
						((t + 0.5) / N) * 2 - 1,
					);
					const mm = channelDistance(d[0]!, d[1]!, d[2]!) * R_MM;
					const o = ((f * N + t) * N + s) * 4;
					const a = faces[o + 3]! / 255;
					if (mm < 1) {
						assert.isBelow(a, 0.15, `face ${f} (${s}, ${t}): rubber`);
						rubber += 1;
					} else if (mm > 5) {
						assert.isAbove(a, 0.65, `face ${f} (${s}, ${t}): leather`);
						assert.isBelow(a, 0.95);
						for (let k = 0; k < 3; k++) {
							assert.isBelow(Math.abs(faces[o + k]! - 127.5), 4);
						}
						leather += 1;
					}
				}
			}
		}
		assert.isAbove(rubber, 100);
		assert.isAbove(leather, 5000);
	});

	test("its leather is its season's", () => {
		assert.deepEqual(leatherFor(1950), BALL_ERAS[0]![1]);
		assert.deepEqual(leatherFor(2026), BALL_ERAS.at(-1)![1]);
		assert.deepEqual(leatherFor(undefined), BALL_ERAS.at(-1)![1]);
		assert.deepEqual(leatherFor(1975), [146, 86, 48]);
		// Brown before the orange ball, lighter after it.
		const sum = (c: readonly number[]) => c[0]! + c[1]! + c[2]!;
		assert.isAbove(sum(leatherFor(1965)), sum(leatherFor(1955)) + 40);
		// Its channels the leather's own grooves before the sixties, black
		// rubber since the seventies.
		const brown = leatherFor(1950);
		assert.deepEqual(channelFor(1950, brown), [72, 38, 22]);
		assert.deepEqual(channelFor(1990, leatherFor(1990)), CHANNEL);
		assert.deepEqual(channelFor(undefined, LEATHER), CHANNEL);
	});
});
