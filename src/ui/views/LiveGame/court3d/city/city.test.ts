import { assert, describe, test } from "vitest";
import { cityFilmOf } from "../../../../../common/cityFilm.ts";
import { readCity } from "./cityFile.ts";
import {
	climateAt,
	type Draw,
	lightOf,
	nightAt,
	seasonOf,
	sunAt,
	timeOf,
	weatherOf,
} from "./citySky.ts";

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
const cityOf = (f: string) =>
	readCity(new Uint8Array(gunzipSync(readFileSync(`${DIR}/${f}`))).buffer);

// Each a city the game knows, small enough for a phone, its parts put back
// whole: every roof's corners its own, every wall up off the ground.
describe("the cities' files", () => {
	test.each(files)("%s", (f) => {
		assert.isBelow(readFileSync(`${DIR}/${f}`).length, 1_750_000);
		const city = cityOf(f);
		assert.strictEqual(
			`${cityFilmOf({ region: city.head.name }, undefined, { season: 2026 })?.key}.bin`,
			f,
		);
		assert.lengthOf(city.head.climate, 12);
		const ms = city.head.shots.reduce((n, s) => n + s.ms, 0);
		assert.isAtLeast(ms, 6000);
		assert.isAtMost(ms, 12_000);

		const faces = new Uint32Array(city.part("roofFaces").buffer);
		assert.strictEqual(faces.length % 3, 0);
		let most = 0;
		for (const i of faces) {
			most = Math.max(most, i);
		}
		assert.strictEqual(most, city.part("roofs").length / 8 - 1);
		const walls = city.part("walls");
		const heights = new Uint16Array(walls.buffer);
		const at = new Int16Array(walls.buffer);
		const [mx, my, half] = city.head.near;
		let least = Infinity;
		let out = 0;
		for (let i = 0; i < walls.length / 2; i += 8) {
			least = Math.min(least, heights[i + 5]! - heights[i + 4]!);
			out = Math.max(
				out,
				Math.abs(at[i]! / 4 - mx),
				Math.abs(at[i + 1]! / 4 - my),
			);
		}
		assert.isAtLeast(least, 0);
		assert.isBelow(out, half * 1.35);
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
		const climates = Object.fromEntries(
			["sf.bin", "den.bin", "nyc.bin"].map((f) => [f, cityOf(f).head.climate]),
		);
		const month = (f: string, m: number) => climates[f]![m]!;
		const drawOf =
			(n: number): Draw =>
			(k) => {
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
	});

	test("the glow of a sun gone down is where it went down", () => {
		const { head } = cityOf("chi.bin");
		// 5:15 PM in Chicago in January: down in the southwest.
		const sun = sunAt(Date.UTC(2027, 0, 20, 23, 15), head.lat, head.lon);
		const light = lightOf(sun, {
			cloud: 0.2,
			rain: 0,
			snow: 0,
			lying: 0,
			fog: 0,
		});
		assert.isBelow(sun[2], 0);
		assert.isBelow(light.glowTo[0], -0.8);
		assert.isAbove(light.glow[0], light.horizon[0]);
	});

	test("its trees by its own year: turned in fall, bare in winter, green where none is cold", () => {
		const on = (f: string, date: string) =>
			seasonOf(cityOf(f).head.climate, Date.parse(date));
		assert.isAbove(on("bos.bin", "2026-10-28").leaves, 0.9);
		assert.isAbove(on("bos.bin", "2026-10-28").turned, 0.5);
		assert.strictEqual(on("bos.bin", "2027-01-20").leaves, 0);
		assert.strictEqual(on("bos.bin", "2027-06-10").turned, 0);
		assert.isAbove(on("bos.bin", "2027-06-10").leaves, 0.95);
		for (const date of ["2026-11-10", "2027-01-20", "2027-04-10"]) {
			assert.strictEqual(on("mia.bin", date).leaves, 1);
			assert.strictEqual(on("mia.bin", date).turned, 0);
		}
		// (Below the equator, the other way round.)
		const { head } = cityOf("syd.bin");
		assert.isAbove(
			climateAt(head.climate, Date.parse("2027-01-20"))[0],
			climateAt(head.climate, Date.parse("2027-07-20"))[0] + 5,
		);
	});

	test("one night's weather whatever the hour, and snow that lies for days", () => {
		const { head } = cityOf("chi.bin");
		const day = (n: number, hour: number) =>
			timeOf(head, "chi", Date.UTC(2027, 0, 1 + n, hour));
		// Noon there and a 10:30 PM tip, which is the next day in UTC.
		assert.deepEqual(day(5, 18).weather, day(6, 4.5).weather);
		assert.strictEqual(
			nightAt(Date.UTC(2027, 0, 7, 4, 30), head.lon).night,
			Date.UTC(2027, 0, 6) / 86_400_000,
		);
		let white = 0;
		let changes = 0;
		const days = 300;
		for (let i = 0; i < days; i++) {
			const on = (n: number) =>
				timeOf(
					head,
					"chi",
					Date.UTC(2000 + (n % 60), 0, 5 + Math.floor(n / 60), 18),
				).weather.lying > 0;
			white += on(i) ? 1 : 0;
			changes += i >= 60 && on(i) !== on(i - 60) ? 1 : 0;
		}
		// (Chicago in January: about half its days, by its weather station.)
		assert.isAbove(white / days, 0.35);
		assert.isBelow(white / days, 0.7);
		assert.isBelow(changes / (days - 60), 0.25);
	});
});
