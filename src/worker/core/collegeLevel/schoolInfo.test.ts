import { describe, expect, test } from "vitest";
import { realSchoolInfoSchema } from "../../../common/types.ts";
import { schoolLogo } from "../../../common/collegeLogo.ts";
import { COLLEGE_CONFERENCES } from "../../../common/collegeSchools.ts";
import { makeSchools } from "./setup.ts";
import {
	applySchoolInfoTo,
	collegeTourneyNamesOf,
	putSchoolLooks,
} from "./schoolInfo.ts";

describe("School Info", () => {
	test("built-in conferences show made-up names; the file's real keys bring the real ones back", () => {
		for (const conf of COLLEGE_CONFERENCES) {
			expect(conf.abbrev).not.toBe(conf.key);
		}
		const { schools, confs } = makeSchools();
		const sec = COLLEGE_CONFERENCES.findIndex((c) => c.key === "SEC");
		expect(confs[sec]!.name).toBe("Magnolia");
		const info = realSchoolInfoSchema.parse({
			conferences: { SEC: { name: "Southeastern", abbrev: "SEC" } },
		});
		applySchoolInfoTo(info, schools, confs);
		expect(confs[sec]).toMatchObject({ name: "Southeastern", abbrev: "SEC" });
	});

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
				[COLLEGE_CONFERENCES[0]!.key]: { name: "Real Conference" },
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

	test("moves schools between conferences and adds conferences", () => {
		const { confs, schools } = makeSchools();
		const [a, b] = schools.filter((s) => s.cid === 0);
		const other = COLLEGE_CONFERENCES[1]!.key;
		const info = realSchoolInfoSchema.parse({
			schools: {
				[a!.abbrev]: {
					conf: "NEWC",
					state: "ZZ",
					stadiumCapacity: 9314,
					location: { city: "Pensacola", latitude: 30.421, longitude: -87.217 },
				},
				[b!.abbrev]: { conf: other },
			},
			conferences: {
				NEWC: { name: "New Conference", abbrev: "NC", tier: 2 },
				NOTIER: { name: "No Tier" },
				[COLLEGE_CONFERENCES[0]!.key]: {
					tier: 3,
					imgURL: "https://example.com/c.png",
				},
			},
			tourneyNames: { national: "Big Dance" },
		});
		const numConfs = confs.length;
		const { changedSchools, changedConfs } = applySchoolInfoTo(
			info,
			schools,
			confs,
		);
		expect(confs.length).toBe(numConfs + 1);
		const added = confs.at(-1)!;
		expect(added).toMatchObject({
			cid: numConfs,
			name: "New Conference",
			abbrev: "NC",
			tier: 2,
			key: "NEWC",
		});
		expect(a!.cid).toBe(added.cid);
		expect(a!.state).toBe("ZZ");
		expect(a!.stadiumCapacity).toBe(9314);
		expect(a!.location?.city).toBe("Pensacola");
		// The rest keep their built-in town, saved on them.
		expect(b!.location?.latitude).toBeTypeOf("number");
		expect(b!.cid).toBe(1);
		expect(confs[0]!.tier).toBe(3);
		expect(confs[0]!.imgURL).toBe("https://example.com/c.png");
		expect(changedSchools.length).toBe(2);
		expect(changedConfs).toBe(2);

		// Again: the added conference is found by its key, not added twice.
		const again = applySchoolInfoTo(info, schools, confs);
		expect(confs.length).toBe(numConfs + 1);
		expect(again.changedSchools.length).toBe(0);
		expect(again.changedConfs).toBe(0);
	});

	test("a school's own building: the game's building and its branded copy", () => {
		const { confs, schools } = makeSchools();
		const a = schools[0]!;
		const arena = {
			building: "chaifetz",
			bin: "https://example.com/bowl-a.bin",
			light: "https://example.com/bowl-a-light.webp",
			seat: "#1d4fb8",
			seatDark: "#141518",
		};
		const info = realSchoolInfoSchema.parse({
			schools: { [a.abbrev]: { arena } },
		});
		const { changedSchools } = applySchoolInfoTo(info, schools, confs);
		expect(changedSchools).toEqual([a]);
		expect(a.arena).toEqual(arena);
		expect(applySchoolInfoTo(info, schools, confs).changedSchools).toEqual([]);
		// (Its files from https only.)
		expect(
			realSchoolInfoSchema.safeParse({
				schools: { A: { arena: { building: "x", bin: "http://a/b.bin" } } },
			}).success,
		).toBe(false);
	});

	test("bad file refused", () => {
		expect(
			realSchoolInfoSchema.safeParse({ schools: { A: { colors: ["#000"] } } })
				.success,
		).toBe(false);
	});

	test("its TV networks are kept, not stripped", () => {
		const networks = [{ network: "X", confs: { ACC: 1 }, scoreBug: {} }];
		const parsed = realSchoolInfoSchema.parse({ networks });
		expect(parsed.networks).toEqual(networks);
	});

	test("puts the file's uniforms on its schools, links kept as links; others left as they are", async () => {
		const { schools } = makeSchools();
		const first = schools[0]!;
		const second = schools[1]!;
		const info = realSchoolInfoSchema.parse({
			schools: {
				[first.abbrev]: {
					jerseySkins: {
						home: "https://example.com/a-home.png",
						away: "https://example.com/a-away.png",
					},
				},
				[second.abbrev]: { name: "No looks" },
			},
		});
		const { changed, letGo } = await putSchoolLooks(info, schools);
		expect(changed).toEqual([first]);
		expect(letGo).toEqual([]);
		expect(first.jerseySkins).toEqual({
			home: "https://example.com/a-home.png",
			away: "https://example.com/a-away.png",
		});
		expect(second.jerseySkins).toBeUndefined();
		// The same again: nothing changes.
		expect((await putSchoolLooks(info, schools)).changed).toEqual([]);
		// Not a picture: refused by the file's check.
		expect(
			realSchoolInfoSchema.safeParse({
				schools: { X: { jerseySkins: { home: "nope" } } },
			}).success,
		).toBe(false);
	});
});

describe("School Info tournament names", () => {
	test("kept by the schema; a conference's tournament put on it", () => {
		const { schools, confs } = makeSchools();
		const sec = COLLEGE_CONFERENCES.findIndex((c) => c.key === "SEC");
		const info = realSchoolInfoSchema.parse({
			conferences: { SEC: { name: "Southeastern", tourney: "SEC Tournament" } },
			tourneyNames: {
				national: "NCAA Tournament",
				regions: ["East", "West", "South", "Midwest"],
				rounds: { national: ["National Championship", "Final Four"] },
				bug: { national: "NCAA {region} {round}" },
				events: [{ name: "Maui", size: 8, when: "feast" }],
				challenges: [{ confs: ["ACC", "SEC"], name: "ACC/SEC Challenge" }],
			},
		});
		applySchoolInfoTo(info, schools, confs);
		expect(confs[sec]!.tourney).toBe("SEC Tournament");
		expect(collegeTourneyNamesOf(info)).toEqual({
			regions: ["East", "West", "South", "Midwest"],
			rounds: { national: ["National Championship", "Final Four"] },
			bug: { national: "NCAA {region} {round}" },
			events: [{ name: "Maui", size: 8, when: "feast" }],
			challenges: [{ confs: ["ACC", "SEC"], name: "ACC/SEC Challenge" }],
		});
		expect(
			collegeTourneyNamesOf(
				realSchoolInfoSchema.parse({ tourneyNames: { national: "X" } }),
			),
		).toBeUndefined();
		expect(
			realSchoolInfoSchema.safeParse({
				tourneyNames: { events: [{ name: "Six", size: 6 }] },
			}).success,
		).toBe(false);
	});
});
