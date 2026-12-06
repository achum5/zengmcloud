import { describe, expect, test } from "vitest";
import { BUILT_IN_ABBREVS } from "./collegeLogo.ts";
import { COLLEGE_TOWNS, schoolLocation } from "./collegeTowns.ts";

describe("college towns", () => {
	test("every built-in school has a town in the United States", () => {
		expect(Object.keys(COLLEGE_TOWNS).length).toBe(BUILT_IN_ABBREVS.length);
		for (const abbrev of BUILT_IN_ABBREVS) {
			const [city, latitude, longitude] = COLLEGE_TOWNS[abbrev]!;
			expect(city.length).toBeGreaterThan(0);
			// Hawaii to Maine.
			expect(latitude).toBeGreaterThan(18);
			expect(latitude).toBeLessThan(49.5);
			expect(longitude).toBeGreaterThan(-160);
			expect(longitude).toBeLessThan(-66);
		}
	});

	test("a school's own town wins, else its built-in one", () => {
		const own = { city: "Pensacola", latitude: 30.421, longitude: -87.217 };
		expect(schoolLocation({ sid: 0, location: own })).toBe(own);
		expect(schoolLocation({ sid: 0 })?.city).toBe(
			COLLEGE_TOWNS[BUILT_IN_ABBREVS[0]!]![0],
		);
		expect(schoolLocation({ sid: 100000 })).toBeUndefined();
	});
});
