import { describe, expect, test } from "vitest";
import { realSchoolInfoSchema } from "../../../common/types.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import { makeSchools } from "./setup.ts";
import { applySchoolInfoTo } from "./schoolInfo.ts";

describe("School Info", () => {
	test("renames listed schools and conferences by built-in abbrev, leaves the rest", () => {
		const { confs, schools } = makeSchools();
		const first = schools[0]!;
		const second = schools[1]!;
		const info = realSchoolInfoSchema.parse({
			schools: {
				[first.abbrev]: {
					region: "Real Town",
					name: "Real Birds",
					abbrev: "RT",
					colors: ["#000000", "#ffffff", "#ff0000"],
				},
				[second.abbrev]: { imgURL: "https://example.com/logo.png" },
				NOPE: { name: "Nobody" },
			},
			conferences: {
				[confs[0]!.abbrev]: { name: "Real Conference" },
			},
		});
		const secondBefore = { ...second };
		const { changedSchools, changedConfs } = applySchoolInfoTo(
			info,
			schools,
			confs,
		);
		expect(changedSchools.length).toBe(2);
		expect(changedConfs).toBe(1);
		expect(first.region).toBe("Real Town");
		expect(first.abbrev).toBe("RT");
		expect(second.name).toBe(secondBefore.name);
		expect(confs[0]!.name).toBe("Real Conference");

		// Renamed with no logo: no built-in letter mark (it would show the old
		// letters). Logo given: that one.
		expect(schoolLogo(first)).toBeUndefined();
		expect(schoolLogo(second)).toBe("https://example.com/logo.png");
		expect(schoolLogo(schools[2]!)).toBe(
			`/img/college/${schools[2]!.abbrev}.svg`,
		);

		// A second press with the same file: keyed by the built-in abbrev, so
		// the renamed school still matches, and nothing changes.
		const again = applySchoolInfoTo(info, schools, confs);
		expect(again.changedSchools.length).toBe(0);
		expect(again.changedConfs).toBe(0);
	});

	test("bad file refused", () => {
		expect(
			realSchoolInfoSchema.safeParse({ schools: { A: { colors: ["#000"] } } })
				.success,
		).toBe(false);
	});
});
