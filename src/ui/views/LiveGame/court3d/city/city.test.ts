import { assert, describe, test } from "vitest";
import { cityFilmOf } from "../../../../../common/cityFilm.ts";
import { readCity } from "./cityFile.ts";
import { leavesOf, lightOf, sunAt, weatherOf } from "./citySky.ts";

// (Node's own, asked for so the page's types don't look for them.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
const {
	readFileSync,
	readdirSync,
}: {
	readFileSync: (path: string) => Uint8Array;
	readdirSync: (path: string) => string[];
} = await importNode("node:fs");
const { gunzipSync }: { gunzipSync: (b: Uint8Array) => Uint8Array } =
	await importNode("node:zlib");

const DIR = "public/img/cities";
const files = readdirSync(DIR).filter((f) => f.endsWith(".bin"));
const read = new Map<string, ReturnType<typeof readCity>>();
const cityOf = (f: string) => {
	const had = read.get(f);
	if (had) {
		return had;
	}
	const b = gunzipSync(readFileSync(`${DIR}/${f}`));
	const city = readCity(new Uint8Array(b).buffer);
	read.set(f, city);
	return city;
};

describe("the cities' files", () => {
	test("each a city the game knows, small enough for a phone", () => {
		assert.isAbove(files.length, 0);
		for (const f of files) {
			assert.isBelow(readFileSync(`${DIR}/${f}`).length, 1_700_000, f);
			const city = cityOf(f);
			assert.strictEqual(
				`${cityFilmOf({ region: city.head.name }, undefined, { season: 2026 })?.key}.bin`,
				f,
			);
			assert.lengthOf(city.head.climate, 12);
			const ms = city.head.shots.reduce((n, s) => n + s.ms, 0);
			assert.isAtLeast(ms, 6000);
			assert.isAtMost(ms, 12_000);
		}
	});

	test("its parts put back whole: every roof's corners its own, every wall up off the ground", () => {
		for (const f of files) {
			const city = cityOf(f);
			const roofs = city.part("roofs");
			const faces = new Uint32Array(city.part("roofFaces").buffer);
			const corners = roofs.length / 8;
			assert.strictEqual(faces.length % 3, 0);
			let most = 0;
			for (const i of faces) {
				most = Math.max(most, i);
			}
			assert.strictEqual(most, corners - 1, f);
			const walls = city.part("walls");
			const heights = new Uint16Array(walls.buffer);
			const [mx, my, half] = city.head.near;
			const at = new Int16Array(walls.buffer);
			for (let i = 0; i < walls.length / 2; i += 8) {
				assert.isAtLeast(heights[i + 5]!, heights[i + 4]!);
				assert.isBelow(Math.abs(at[i]! / 4 - mx), half * 1.35);
				assert.isBelow(Math.abs(at[i + 1]! / 4 - my), half * 1.35);
			}
		}
	});
});

describe("its sky", () => {
	test("the sun where the almanac has it", () => {
		// Greenwich, the June solstice's noon: 62 degrees up, due south.
		const [x, y, z] = sunAt(Date.UTC(2026, 5, 21, 12, 2), 51.48, 0);
		assert.closeTo((Math.asin(z) * 180) / Math.PI, 61.95, 0.2);
		assert.closeTo(x, 0, 0.01);
		assert.isBelow(y, 0);
	});

	test("the city's lights on by night, off by day", () => {
		const fine = { cloud: 0.2, rain: 0, snow: 0, lying: 0, fog: 0 };
		const up = (deg: number): [number, number, number] => [
			Math.cos((deg * Math.PI) / 180),
			0,
			Math.sin((deg * Math.PI) / 180),
		];
		assert.strictEqual(lightOf(up(-20), fine).night, 1);
		assert.strictEqual(lightOf(up(40), fine).night, 0);
	});

	test("weather off its month: no snow in San Francisco, some in Denver, the same asked twice", () => {
		const month = (f: string, m: number) => cityOf(f).head.climate[m]!;
		const drawOf = (n: number) => (k: number) => {
			const v = Math.sin(n * 127.1 + k * 311.7) * 43_758.5453;
			return v - Math.floor(v);
		};
		const count = (f: string, m: number, has: "snow" | "lying" | "rain") => {
			let n = 0;
			for (let i = 0; i < 500; i++) {
				n += weatherOf(month(f, m), 0, drawOf(i))[has] > 0 ? 1 : 0;
			}
			return n / 500;
		};
		assert.strictEqual(count("sf.bin", 0, "snow"), 0);
		assert.isAbove(count("sf.bin", 0, "rain"), 0.04);
		assert.isAbove(count("den.bin", 0, "lying"), 0.05);
		assert.strictEqual(count("den.bin", 6, "lying"), 0);
		assert.deepEqual(
			weatherOf(month("nyc.bin", 0), 0, drawOf(3)),
			weatherOf(month("nyc.bin", 0), 0, drawOf(3)),
		);
		assert.strictEqual(leavesOf(-2), 0);
		assert.strictEqual(leavesOf(20), 1);
	});
});
