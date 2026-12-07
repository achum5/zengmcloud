import { describe, expect, test } from "vitest";
import {
	collegeAwardBrandName,
	collegeAwardTypeShown,
	collegeBrandName,
	collegeBrandsOf,
	collegeBrandTitleText,
} from "./collegeBrands.ts";
import { realSchoolInfoSchema } from "./types.ts";

const file = {
	efficiencyRatings: { name: "KenPom", imgURL: "https://x/kenpom.png" },
	top25: { name: "AP Top 25" },
	poy: { name: "Naismith Player of the Year" },
	aa: { name: "AP All-America" },
	hallOfFame: { name: "National Collegiate Basketball Hall of Fame" },
	nonsense: { name: "dropped" },
	bracketology: {},
};

describe("collegeBrands", () => {
	test("only known keys with a name or a logo are kept", () => {
		const brands = collegeBrandsOf(file)!;
		expect(Object.keys(brands).sort()).toEqual([
			"aa",
			"efficiencyRatings",
			"hallOfFame",
			"poy",
			"top25",
		]);
		expect(collegeBrandsOf({})).toBeUndefined();
		expect(realSchoolInfoSchema.safeParse({ brands: file }).success).toBe(true);
	});

	test("a logo stands for the words of the name its picture is named for", () => {
		const base = "https://raw.githubusercontent.com/x/main/college/brands/";
		expect(collegeBrandTitleText("KenPom", `${base}kenpom.png`)).toBe("");
		expect(collegeBrandTitleText("AP Top 25", `${base}ap.png`)).toBe("Top 25");
		expect(collegeBrandTitleText("Bracketology", `${base}espn.png`)).toBe(
			"Bracketology",
		);
		expect(
			collegeBrandTitleText("247Sports Team Rankings", `${base}247sports.png`),
		).toBe("Team Rankings");
		expect(collegeBrandTitleText("APR Rankings", `${base}ap.png?v=2`)).toBe(
			"APR Rankings",
		);
		expect(collegeBrandTitleText("ESPN: Bracketology", "espn.svg")).toBe(
			"Bracketology",
		);
		expect(collegeBrandTitleText("Top 25", "https://x/")).toBe("Top 25");
	});

	test("names fall back to the game's", () => {
		const brands = collegeBrandsOf(file);
		expect(collegeBrandName(brands, "efficiencyRatings")).toBe("KenPom");
		expect(collegeBrandName(brands, "bracketology")).toBe("Projected Bracket");
		expect(collegeBrandName(undefined, "top25")).toBe("Top 25");
	});

	test("award rows and player award lists", () => {
		const brands = collegeBrandsOf(file);
		expect(
			collegeAwardBrandName(brands, {
				shortName: "POY",
				name: "Player of the Year",
			}),
		).toBe("Naismith Player of the Year");
		// A conference's own Player of the Year keeps its name.
		expect(
			collegeAwardBrandName(brands, {
				shortName: "POY",
				name: "Player of the Year",
				group: { type: "conf", cid: 0 },
			}),
		).toBe("Player of the Year");
		expect(collegeAwardTypeShown(brands, "College Player of the Year")).toBe(
			"Naismith Player of the Year",
		);
		expect(collegeAwardTypeShown(brands, "Second Team All-America")).toBe(
			"Second Team AP All-America",
		);
		expect(collegeAwardTypeShown(brands, "First Team All-Freshman")).toBe(
			"First Team All-Freshman",
		);
		expect(
			collegeAwardTypeShown(brands, "Inducted into the College Hall of Fame"),
		).toBe("Inducted into the National Collegiate Basketball Hall of Fame");
		expect(collegeAwardTypeShown(undefined, "All-ACC Team")).toBe(
			"All-ACC Team",
		);
	});
});
