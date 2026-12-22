import { assert, describe, test } from "vitest";
import {
	COURT_ART_AREAS,
	COURT_MOTIFS,
	type CourtArtArea,
	courtArtProblem,
	DRAWN_LETTERING,
	SKYLINE_CITIES,
} from "../../../../common/courtArt.ts";
import { COLLEGE_MARKS, PRO_MARKS } from "../../../../common/courtMarks.ts";
import { STOCK_COURT_TEAMS } from "../../../../common/stockCourts.ts";
import teamInfos from "../../../../common/teamInfos.ts";
import { areaPath } from "./areas.ts";
import { letterPath } from "./letters.ts";
import { MOTIFS } from "./motifs.ts";
import { SKYLINES } from "./skylines.data.ts";

const drawable = (d: string) =>
	d.startsWith("M") && !/NaN|Infinity|undefined|e[+-]\d/.test(d);

describe("floor art", () => {
	test("every motif draws, at any size, and none is a heavy drawing", () => {
		for (const name of Object.keys(COURT_MOTIFS)) {
			if (name === "logo" || name === "skyline") {
				continue;
			}
			for (const size of [0.4, 1, 2.5]) {
				const { shapes } = MOTIFS[name as keyof typeof MOTIFS](size);
				assert.isTrue(
					shapes.some((s) => s.d !== ""),
					name,
				);
				let long = 0;
				for (const s of shapes) {
					assert.isTrue(s.d === "" || drawable(s.d), `${name} ${size}`);
					long += s.d.length;
				}
				if (size === 1) {
					assert.isBelow(long, 300_000, name);
				}
			}
		}
	});

	test("the editor's cities are the ones there is a skyline of", () => {
		assert.sameMembers(SKYLINE_CITIES, Object.keys(SKYLINES));
		for (const d of Object.values(SKYLINES)) {
			assert.isTrue(drawable(d));
		}
	});

	test("every part of a floor has an outline, college lines or pro", () => {
		for (const area of Object.keys(COURT_ART_AREAS) as CourtArtArea[]) {
			for (const marks of [PRO_MARKS, COLLEGE_MARKS]) {
				assert.isTrue(drawable(areaPath(area, marks)), area);
			}
		}
	});

	test("every built-in team's city and name can be written in every lettering, inside its place", () => {
		for (const lettering of DRAWN_LETTERING) {
			for (const key of STOCK_COURT_TEAMS) {
				const t = teamInfos[key]!;
				for (const text of [t.region, t.name]) {
					const set = letterPath(lettering, text, 3.7, 20);
					assert.isDefined(set, `${lettering}: ${text}`);
					assert.isAtMost(set!.w, 20 + 1e-6);
					assert.isAtMost(set!.h, 3.7 + 1e-6);
				}
			}
		}
		assert.isUndefined(letterPath("wide", "\u6771\u4eac", 4, 18));
	});

	test("what is wrong with a court's art is said", () => {
		assert.isUndefined(courtArtProblem([{ motif: "waves", color: "#fff" }]));
		assert.isString(courtArtProblem([{ motif: "nope", color: "#fff" }]));
		assert.isString(courtArtProblem([{ motif: "waves" }]));
		assert.isString(
			courtArtProblem([{ motif: "waves", color: "#fff", size: "2" }]),
		);
		assert.isString(courtArtProblem("waves"));
	});
});
