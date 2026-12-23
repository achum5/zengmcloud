import { generate, svgsIndex } from "facesjs";
import { assert, describe, test } from "vitest";
import type { Race } from "../../common/types.ts";
import { resetG } from "../../test/helpers.ts";
import realFaceTable from "../data/realFaceTable.json";
import { generateFace } from "./face.ts";
import {
	FACIAL_HAIR_STOOD_FOR,
	HAIR_RECEDING,
	HAIR_STOOD_FOR,
	tierOf,
} from "./faceCatalog.ts";
import { g } from "./index.ts";
import {
	ageFace,
	applyFaceAgingHistory,
	applyRealisticFace,
	facialHairForAge,
	facialHairLevel,
	HAIR_BALD,
	HAIR_THINNING,
	NEVER_GENERATE,
	REAL_FACE_TABLE,
} from "./realisticFaces.ts";

// REALISTIC FACES ARE DRAWN FROM THE REAL FACES (data/realFaceTable.json,
// fitted by tools/fit-real-faces.ts from achum5/bbgm-real-faces). These hold
// the generator to the table and the table to the rules a face lives by.

const seeded = (seed: number) => {
	let a = seed >>> 0;
	return () => {
		a += 0x6d2b79f5;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const RACES: Race[] = ["black", "brown", "white", "asian"];

const build = (race: Race, age: number, pid: number, bmi?: number) => {
	const face = generate({ jersey: { id: "jersey" } }, { gender: "male", race });
	applyRealisticFace(face, { age, race, pid, bmi, rand: seeded(pid * 31 + 7) });
	return face;
};

// Total variation distance between two distributions.
const tvd = (p: Record<string, number>, q: Record<string, number>) => {
	const keys = new Set([...Object.keys(p), ...Object.keys(q)]);
	let sum = 0;
	for (const key of keys) {
		sum += Math.abs((p[key] ?? 0) - (q[key] ?? 0));
	}
	return sum / 2;
};

const shares = (values: string[]) => {
	const out: Record<string, number> = {};
	for (const v of values) {
		out[v] = (out[v] ?? 0) + 1 / values.length;
	}
	return out;
};

describe("the table", () => {
	test("only draws men's drawings facesjs has", () => {
		for (const race of [...RACES, "all"] as const) {
			for (const [part, weights] of Object.entries(
				REAL_FACE_TABLE.races[race].parts,
			)) {
				const catalog = (svgsIndex as Record<string, string[]>)[part]!;
				for (const id of Object.keys(weights)) {
					assert.include(catalog, id, `${race} ${part}`);
					assert.isFalse(id.startsWith("female"), `${race} ${part} ${id}`);
				}
				const sum = Object.values(weights).reduce((a, b) => a + b, 0);
				assert.closeTo(sum, 1, 0.01, `${race} ${part}`);
			}
			assert.notProperty(REAL_FACE_TABLE.races[race].parts.hair, HAIR_BALD);
			assert.notProperty(REAL_FACE_TABLE.races[race].parts.hair, HAIR_THINNING);
		}
	});

	test("facial hair never thins out with age, and a beard is inside a goatee's share", () => {
		for (const race of [...RACES, "all"] as const) {
			const { light, medium, heavy } = REAL_FACE_TABLE.races[race].facialHair;
			for (let i = 0; i < light.length; i++) {
				assert.isAtMost(heavy[i]!, medium[i]!, race);
				assert.isAtMost(medium[i]!, light[i]!, race);
				if (i > 0) {
					assert.isAtLeast(light[i]!, light[i - 1]!, race);
					assert.isAtLeast(heavy[i]!, heavy[i - 1]!, race);
				}
			}
		}
	});
});

describe("a generated league looks like the real one", () => {
	test("each part turns up as often as the real faces of his ancestry wear it", () => {
		for (const race of ["black", "brown", "white"] as const) {
			const faces = Array.from({ length: 3000 }, (_, i) =>
				build(race, 25, i + 1),
			);
			for (const part of ["head", "nose", "mouth", "eye", "hair"] as const) {
				const drawn = shares(faces.map((f) => (f as any)[part].id));
				const table = REAL_FACE_TABLE.races[race].parts[part];
				assert.isBelow(tvd(drawn, table), 0.08, `${race} ${part}`);
			}
		}
	});

	test("drawings newer than the real faces take only from the ones they stood in for", () => {
		const sum = (w: Record<string, number>) =>
			Object.values(w).reduce((a, b) => a + b, 0);
		for (const race of RACES) {
			const now = REAL_FACE_TABLE.races[race].parts.hair;
			const was = (realFaceTable.races as any)[race].parts.hair;
			assert.closeTo(sum(now), sum(was), 1e-9);
			for (const [id, others] of Object.entries(HAIR_STOOD_FOR[race])) {
				assert.include(svgsIndex.hair, id);
				if (was[id]) {
					assert.isAbove(now[id]!, was[id] * 0.2, `${race} ${id}`);
				}
				for (const other of Object.keys(others)) {
					assert.include(svgsIndex.hair, other);
				}
			}
		}
		// Each beard stays in the tier it came out of: a man never thins out.
		for (const [id, others] of Object.entries(FACIAL_HAIR_STOOD_FOR)) {
			for (const other of Object.keys(others)) {
				assert.include(svgsIndex.facialHair, other);
				assert.strictEqual(tierOf(other), tierOf(id), other);
				assert.isFalse(NEVER_GENERATE.has(other), other);
			}
		}
		const faces = Array.from({ length: 3000 }, (_, i) =>
			build("black", 25, i + 1),
		);
		const locs = faces.filter((f) => f.hair.id === "locs-long");
		assert.isAbove(locs.length, 20);
		assert.isTrue(locs.every((f) => f.hairBg.id === "locs-long"));
		assert.isTrue(faces.every((f) => f.hair.id !== HAIR_RECEDING));
	});

	test("facial hair by age is the real league's", () => {
		for (const age of [19, 22, 25, 28, 32]) {
			const faces = Array.from({ length: 2000 }, (_, i) =>
				build("black", age, i + 1),
			);
			const i = age - REAL_FACE_TABLE.ages[0];
			const curves = REAL_FACE_TABLE.races.black.facialHair;
			const any =
				faces.filter((f) => f.facialHair.id !== "none").length / faces.length;
			const full =
				faces.filter((f) => facialHairLevel(f.facialHair.id) === 3).length /
				faces.length;
			assert.closeTo(any, curves.light[i]!, 0.04, `any at ${age}`);
			assert.closeTo(full, curves.heavy[i]!, 0.04, `full at ${age}`);
		}
	});

	test("never a banned style, a hat or eye black", () => {
		for (let pid = 1; pid <= 3000; pid++) {
			const f = build(RACES[pid % 4]!, 19 + (pid % 20), pid);
			assert.isFalse(NEVER_GENERATE.has(f.facialHair.id), f.facialHair.id);
			assert.include(["none", "headband", "headband-high"], f.accessories.id);
			assert.notStrictEqual(f.hair.id, HAIR_THINNING);
		}
	});

	test("a grin comes with its smile line; a straight mouth mostly without", () => {
		let grins = 0;
		let grinLines = 0;
		let flat = 0;
		let flatLines = 0;
		for (let pid = 1; pid <= 3000; pid++) {
			const f = build("black", 22, pid);
			const lined = f.smileLine.id !== "none";
			if (f.mouth.id === "smile3" || f.mouth.id === "smile") {
				grins += 1;
				grinLines += lined ? 1 : 0;
			} else if (f.mouth.id === "mouth5" || f.mouth.id === "mouth2") {
				flat += 1;
				flatLines += lined ? 1 : 0;
			}
		}
		assert.isAbove(grinLines / grins, 0.9);
		assert.isBelow(flatLines / flat, 0.1);
	});

	test("a heavier man is drawn wider", () => {
		const width = (bmi: number) => {
			let sum = 0;
			for (let pid = 1; pid <= 1500; pid++) {
				sum += build("black", 24, pid, bmi).body.size;
			}
			return sum / 1500;
		};
		assert.isAbove(width(27.5), width(21) + 0.03);
	});
});

describe("built at an age or aged into it, the same man", () => {
	test("facial hair: a face built at 31 wears what one grown there from 19 does", () => {
		for (const race of RACES) {
			for (let pid = 1; pid <= 400; pid++) {
				const rand = seeded(pid);
				let id = facialHairForAge(19, rand, pid, race);
				for (let age = 20; age <= 31; age++) {
					const f: any = {
						facialHair: { id },
						head: { shave: "" },
						hair: { id: "short" },
					};
					// Only the beard is under test; ageFace's other steps read
					// the rest of the face.
					id = facialHairStep(f, age, pid, race);
				}
				assert.strictEqual(
					id,
					facialHairForAge(31, rand, pid, race),
					`${race} pid ${pid}`,
				);
			}
		}
	});

	test("a whole career never goes backwards", () => {
		for (let pid = 1; pid <= 300; pid++) {
			const race = RACES[pid % 4]!;
			const f = build(race, 19, pid);
			let level = facialHairLevel(f.facialHair.id);
			let lines = 0;
			let fat = f.fatness;
			const rand = seeded(pid + 99);
			for (let age = 20; age <= 39; age++) {
				ageFace(f, age, pid, rand);
				const now = facialHairLevel(f.facialHair.id);
				assert.isAtLeast(now, level, `pid ${pid} at ${age}`);
				level = now;
				const lineCount =
					(f.smileLine.id !== "none" ? 1 : 0) +
					(f.eyeLine.id !== "none" ? 1 : 0) +
					(/^forehead/.test(f.miscLine.id) ? 1 : 0);
				assert.isAtLeast(lineCount, lines, `pid ${pid} at ${age}`);
				lines = lineCount;
				assert.isAtLeast(f.fatness, fat);
				fat = f.fatness;
			}
		}
	});

	test("a face made before these rules is only changed when the years change it", () => {
		// A clean-shaven 30-year-old from an old save, whose place says he
		// would have had a beard for years: aging him a season does not hand
		// him one all at once.
		let changed = 0;
		for (let pid = 1; pid <= 500; pid++) {
			const f: any = generate(
				{ jersey: { id: "jersey" } },
				{ gender: "male", race: "black" },
			);
			f.facialHair.id = "none";
			f.smileLine.id = "none";
			const before = facialHairForAge(30, seeded(1), pid, "black");
			ageFace(f, 31, pid, seeded(pid));
			if (before !== "none" && f.facialHair.id !== "none") {
				changed += 1;
			}
		}
		// Only the few whose place one of the tiers' curves crosses between 30
		// and 31 - not the nine in ten it says would be wearing one by now.
		assert.isBelow(changed / 500, 0.12);
	});
});

describe("relatives", () => {
	test("a son keeps the features facesjs kept from his father", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		let kept = 0;
		let total = 0;
		for (let i = 0; i < 60; i++) {
			const father = generateFace({ race: "black", age: 30, pid: i });
			const son = generateFace({ relative: father, age: 20, pid: 7000 + i });
			for (const part of ["head", "eye", "eyebrow", "nose", "mouth", "ear"]) {
				total += 1;
				if ((son as any)[part].id === (father as any)[part].id) {
					kept += 1;
				}
			}
		}
		// facesjs keeps about three in four of a father's features.
		assert.isAbove(kept / total, 0.5);
	});
});

describe("replaying an existing league", () => {
	test("keeps his features and colours", () => {
		const f: any = generate(
			{ jersey: { id: "jersey" } },
			{ gender: "male", race: "black" },
		);
		f.mouth.id = "mouth7";
		f.head.id = "head9";
		const color = f.body.color;
		applyFaceAgingHistory({
			face: f,
			rookieAge: 20,
			currentAge: 30,
			pid: 5,
			race: "black",
			rand: seeded(5),
		});
		assert.strictEqual(f.mouth.id, "mouth7");
		assert.strictEqual(f.head.id, "head9");
		assert.strictEqual(f.body.color, color);
	});
});

// One season's facial hair step on its own, through ageFace.
const facialHairStep = (
	f: any,
	age: number,
	pid: number,
	race: Race,
): string => {
	const face: any = generate(
		{ jersey: { id: "jersey" } },
		{ gender: "male", race },
	);
	face.facialHair.id = f.facialHair.id;
	// Skin that reads as his ancestry, as ageFace reads it.
	face.body.color = {
		black: "#7a4a36",
		brown: "#c49070",
		white: "#eccbb5",
		asian: "#f0c39f",
	}[race];
	ageFace(face, age, pid, seeded(age));
	return face.facialHair.id;
};
