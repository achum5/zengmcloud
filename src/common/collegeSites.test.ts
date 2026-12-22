import { assert, describe, test } from "vitest";
import {
	confTourneySite,
	eventSite,
	firstWeekendSites,
	milesBetween,
	nationalSitesFor,
	neutralCrowd,
	neutralGameSite,
	siteLine,
} from "./collegeSites.ts";

const DURHAM = { latitude: 36.0, longitude: -78.94 };
const LAWRENCE = { latitude: 38.97, longitude: -95.24 };
const SPOKANE_AREA = { latitude: 47.67, longitude: -117.4 };
const PULLMAN = { latitude: 46.73, longitude: -117.18 };

describe("neutral sites", () => {
	test("the national tournament's real host cities, by season", () => {
		const s2027 = nationalSitesFor(2027, undefined);
		assert.deepEqual(
			s2027.opening.map((s) => s.city),
			["Dayton", "Wichita"],
		);
		assert.strictEqual(s2027.first.length, 8);
		assert.include(
			s2027.first.map((s) => s.city),
			"Pittsburgh",
		);
		assert.strictEqual(s2027.final.city, "Detroit");
		assert.strictEqual(s2027.final.kind, "dome");
		assert.isAbove(s2027.final.seats, 60000);
		const s2028 = nationalSitesFor(2028, undefined);
		assert.strictEqual(s2028.final.city, "Las Vegas");
		// (Later seasons from the pools, eight different cities each.)
		const later = nationalSitesFor(2041, undefined);
		assert.strictEqual(new Set(later.first.map((s) => s.city)).size, 8);
		assert.strictEqual(later.regional.length, 4);
	});

	test("a file's sites win, season first, then its pool", () => {
		const detroit = { city: "Detroit", state: "MI", seats: 70000 };
		const own = { city: "Somewhere", seats: 9999 };
		const names = {
			sites: {
				seasons: { "2030": { final: own } },
				pool: { final: detroit },
			},
		};
		assert.strictEqual(nationalSitesFor(2030, names).final, own);
		assert.strictEqual(nationalSitesFor(2031, names).final, detroit);
	});

	test("the pool's domes take the title game in turn", () => {
		const finals = ["Houston", "Detroit", "Atlanta"].map((city) => ({
			city,
			seats: 70000,
		}));
		const names = { sites: { pool: { finals } } };
		assert.sameMembers(
			[2040, 2041, 2042].map((s) => nationalSitesFor(s, names).final.city),
			["Houston", "Detroit", "Atlanta"],
		);
	});

	test("the top seeds go to the city nearest them, two groups a city", () => {
		const sites = nationalSitesFor(2027, undefined).first;
		const groups = Array.from({ length: 16 }, (_, k) => ({
			line: [1, 4, 3, 2][k % 4]!,
			order: Math.floor(k / 4),
			half: (Math.floor(k / 4) % 2 === 0 ? 0 : 1) as 0 | 1,
			...(k === 0 ? { home: DURHAM } : k === 4 ? { home: PULLMAN } : {}),
		}));
		const picked = firstWeekendSites(sites, groups);
		// Each city twice.
		const counts = new Map<number, number>();
		for (const k of picked) {
			counts.set(k, (counts.get(k) ?? 0) + 1);
		}
		assert.strictEqual(counts.size, 8);
		assert.isTrue([...counts.values()].every((n) => n === 2));
		// The East's 1 seed near home on its nights, the West's at Spokane.
		assert.strictEqual(sites[picked[0]!]!.city, "Pittsburgh");
		assert.strictEqual(sites[picked[4]!]!.city, "Sacramento");
	});

	test("a conference's tournament in a city near its schools, its size", () => {
		const power = confTourneySite(1, [DURHAM, LAWRENCE]);
		assert.isAtLeast(power.seats, 14000);
		const small = confTourneySite(4, [PULLMAN, SPOKANE_AREA]);
		assert.isAtMost(small.seats, 6000);
		assert.isBelow(
			milesBetween(PULLMAN, {
				latitude: small.latitude!,
				longitude: small.longitude!,
			}),
			400,
		);
	});

	test("events: the file's by name, else the game's", () => {
		const resort = { city: "Paradise Island", seats: 3500 };
		const names = {
			events: [{ name: "Big One", size: 8 as const, site: resort }],
		};
		assert.strictEqual(eventSite(0, "Big One", names), resort);
		assert.notStrictEqual(eventSite(0, "Other", names), resort);
		assert.isString(eventSite(3, "", undefined).city);
	});

	test("a neutral regular-season game between two schools", () => {
		const s = neutralGameSite(DURHAM, LAWRENCE);
		assert.isAtLeast(s.seats, 15000);
	});

	test("crowds by round: the semifinals huge, the opening round smaller", () => {
		const draws: [number, number] = [0.6, 0.5];
		const miles: [number, number] = [300, 600];
		const final = neutralCrowd({
			kind: "final",
			stage: 0,
			seats: 72000,
			draws,
			miles,
			luck: 0.5,
		});
		const opening = neutralCrowd({
			kind: "opening",
			stage: 0,
			seats: 13400,
			draws: [0.2, 0.2],
			miles,
			luck: 0.5,
		});
		const first = neutralCrowd({
			kind: "first",
			stage: 0,
			seats: 19000,
			draws,
			miles,
			luck: 0.5,
		});
		assert.isAbove(final.att, 65000);
		assert.isBelow(opening.att, 13400);
		assert.isAbove(opening.att, 9000);
		assert.isAbove(first.att, 12000);
		assert.isAbove(final.energy, first.energy);
		assert.isAbove(first.energy, opening.energy);
		// Each side's share: a near school brings more than a far one.
		const near = neutralCrowd({
			kind: "first",
			stage: 0,
			seats: 19000,
			draws: [0.5, 0.5],
			miles: [20, 2000],
			luck: 0.5,
		});
		assert.isAbove(near.fans[0], near.fans[1]);
		assert.isAtMost(near.fans[0] + near.fans[1], 0.8);
		assert.isAtLeast(near.fans[1], 0.05);
	});

	test("small conference tournaments draw small crowds", () => {
		const low = neutralCrowd({
			kind: "conf",
			stage: 0,
			seats: 6000,
			draws: [0.15, 0.1],
			miles: [100, 200],
			confTier: 4,
			luck: 0.5,
		});
		assert.isBelow(low.att, 2500);
	});

	test("the box score's line", () => {
		assert.strictEqual(
			siteLine({ arena: "Ford Field", city: "Detroit", state: "MI", seats: 1 }),
			"Ford Field, Detroit, MI",
		);
		assert.strictEqual(
			siteLine({ city: "Dayton", state: "OH", seats: 1 }),
			"Dayton, OH",
		);
	});
});
