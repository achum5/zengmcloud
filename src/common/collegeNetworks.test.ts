import { assert, describe, test } from "vitest";
import {
	collegeNetworkFor,
	parseCollegeNetworks,
	type CollegeNetwork,
} from "./collegeNetworks.ts";
import type { ScoreBugStyle } from "./types.ts";

const bug = (text: string): ScoreBugStyle => ({
	width: 400,
	height: 50,
	pieces: [{ show: "text", x: 0, y: 0, w: 400, h: 50, text }],
});

const ESPN: CollegeNetwork = {
	network: "ESPN",
	confs: { ACC: 0.4, SEC: 0.4 },
	others: 1,
	top: true,
	tourneys: ["second"],
	scoreBug: bug("ESPN"),
};
const ACCN: CollegeNetwork = {
	network: "ACC Network",
	confs: { ACC: 0.6 },
	scoreBug: bug("ACCN"),
};
const CBS: CollegeNetwork = {
	network: "CBS",
	confs: { B1G: 1 },
	top: true,
	scoreBug: bug("CBS"),
};
const MADNESS: CollegeNetwork = {
	network: "March Madness",
	tourneys: ["national"],
	scoreBug: bug("MM"),
};
const ALL = [ESPN, ACCN, CBS, MADNESS];

const pick = (
	gid: number,
	conf: string | undefined,
	kind: "reg" | "conf" | "ncaa" | "nit" = "conf",
	ranked = false,
) => collegeNetworkFor(ALL, { gid, kind, conf, ranked })?.network;

describe("collegeNetworkFor", () => {
	test("a conference's games go to its networks by share", () => {
		const counts = new Map<string | undefined, number>();
		for (let gid = 0; gid < 4000; gid++) {
			const n = pick(10_000_000 + gid, "ACC");
			counts.set(n, (counts.get(n) ?? 0) + 1);
		}
		assert.deepEqual([...counts.keys()].sort(), ["ACC Network", "ESPN"]);
		assert.closeTo(counts.get("ACC Network")! / 4000, 0.6, 0.04);
	});

	test("ranked games go to the top networks", () => {
		for (let gid = 0; gid < 200; gid++) {
			assert.strictEqual(pick(gid, "ACC", "conf", true), "ESPN");
		}
	});

	test("unlisted conferences go to the others network", () => {
		assert.strictEqual(pick(5, "MAAC"), "ESPN");
		assert.strictEqual(pick(5, undefined), "ESPN");
	});

	test("national tournaments", () => {
		assert.strictEqual(pick(5, "ACC", "ncaa"), "March Madness");
		assert.strictEqual(pick(5, "B1G", "nit"), "ESPN");
		assert.isUndefined(
			collegeNetworkFor([ACCN], {
				gid: 1,
				kind: "ncaa",
				conf: "ACC",
				ranked: false,
			}),
		);
	});

	test("a season's look: networks with from/to only in those seasons", () => {
		const old = { ...MADNESS, network: "March Madness 2010", to: 2011 };
		const now = { ...MADNESS, from: 2012 };
		const at = (season: number) =>
			collegeNetworkFor([old, now], {
				gid: 7,
				kind: "ncaa",
				conf: "ACC",
				ranked: false,
				season,
			})?.network;
		assert.strictEqual(at(2008), "March Madness 2010");
		assert.strictEqual(at(2011), "March Madness 2010");
		assert.strictEqual(at(2026), "March Madness");
	});

	test("the same game, the same network", () => {
		assert.strictEqual(pick(12345678, "ACC"), pick(12345678, "ACC"));
	});
});

describe("parseCollegeNetworks", () => {
	test("keeps the college fields", () => {
		const out = parseCollegeNetworks(structuredClone(ALL));
		assert.deepEqual(out, ALL);
	});

	test("refuses bad fields", () => {
		assert.isString(parseCollegeNetworks([{ ...ESPN, confs: { ACC: "a" } }]));
		assert.isString(parseCollegeNetworks([{ ...ESPN, tourneys: ["final"] }]));
		assert.isString(parseCollegeNetworks([{ ...ESPN, extra: 1 }]));
		assert.isString(parseCollegeNetworks({}));
	});
});
