import { assert, describe, test } from "vitest";
import defaultColleges from "../worker/data/defaultColleges.ts";
import { PLAYER } from "./constants.ts";
import {
	COLLEGE_COLORS,
	COUNTRY_COLORS,
	lastSchoolRow,
	prospectUniform,
} from "./prospectColors.ts";
import { schoolTid } from "./college.ts";

describe("prospect colors", () => {
	test("every college the game can assign has colors", () => {
		const missing = Object.keys(defaultColleges).filter(
			(college) => !COLLEGE_COLORS[college],
		);
		assert.deepStrictEqual(missing, []);
	});

	test("every color is a hex triple", () => {
		for (const colors of [
			...Object.values(COLLEGE_COLORS),
			...Object.values(COUNTRY_COLORS),
		]) {
			assert.strictEqual(colors.length, 3);
			for (const c of colors) {
				assert.match(c, /^#[\da-f]{6}$/);
			}
		}
	});

	test("a prospect wears his college, else his country", () => {
		assert.deepStrictEqual(
			prospectUniform({
				tid: PLAYER.UNDRAFTED,
				college: "Duke",
				born: { loc: "Ohio, USA" },
			})?.colors,
			COLLEGE_COLORS.Duke,
		);
		assert.deepStrictEqual(
			prospectUniform({
				tid: PLAYER.UNDRAFTED,
				college: "",
				born: { loc: "Vilnius, Lithuania" },
			})?.colors,
			COUNTRY_COLORS.Lithuania,
		);
		// An unknown college falls through to the country.
		assert.deepStrictEqual(
			prospectUniform({
				tid: PLAYER.UNDRAFTED,
				college: "Oak Hill Academy",
				born: { loc: "Tokyo, Japan" },
			})?.colors,
			COUNTRY_COLORS.Japan,
		);
	});

	test("only draft prospects get one", () => {
		assert.strictEqual(
			prospectUniform({ tid: 0, college: "Duke", born: { loc: "USA" } }),
			undefined,
		);
		assert.strictEqual(
			prospectUniform({
				tid: PLAYER.FREE_AGENT,
				college: "Duke",
				born: { loc: "USA" },
			}),
			undefined,
		);
	});

	test("his last school is his last stats row at a school", () => {
		const rows = [
			{ tid: schoolTid(4), season: 2025 },
			{ tid: schoolTid(9), season: 2026 },
			{ tid: schoolTid(9), season: 2027 },
		];
		assert.strictEqual(lastSchoolRow(rows), rows[2]);
		// Pro rows after it don't count; no school rows, no school.
		assert.strictEqual(
			lastSchoolRow([...rows, { tid: 3, season: 2028 }]),
			rows[2],
		);
		assert.strictEqual(lastSchoolRow([{ tid: 3, season: 2028 }]), undefined);
		assert.strictEqual(lastSchoolRow([]), undefined);
	});
});
