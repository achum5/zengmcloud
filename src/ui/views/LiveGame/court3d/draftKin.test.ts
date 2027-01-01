import { faceToSvgString, generate, svgsIndex, type FaceConfig } from "facesjs";
import { assert, describe, test } from "vitest";
import { faceFor } from "./crewWho.ts";
import {
	hairKind,
	isFemale,
	kinBuild,
	kinFace,
	shadeOf,
	type Relation,
} from "./draftKin.ts";

const RACES = ["black", "white", "brown", "asian"] as const;
const WHO: Relation[] = [
	"mom",
	"dad",
	"brother",
	"sister",
	"uncle",
	"aunt",
	"grandpa",
	"grandma",
];
// A prospect: a face of his own, anybody's.
const him = (pid: number) => {
	const race = RACES[pid % RACES.length]!;
	return { race, face: faceFor(`prospect|${pid}`, false, race) };
};
const FEATURES = ["head", "eye", "eyebrow", "ear", "nose", "mouth"] as const;
const shared = (a: FaceConfig, b: FaceConfig) =>
	FEATURES.filter((f) => a[f].id === b[f].id).length;
const rgb = (c: string) =>
	[1, 3, 5].map((i) => Number.parseInt(c.slice(i, i + 2), 16)) as [
		number,
		number,
		number,
	];
const apart = (a: string, b: string) => {
	const [p, q] = [rgb(a), rgb(b)];
	return Math.hypot(p[0] - q[0], p[1] - q[1], p[2] - q[2]);
};
// What faces.js makes of a face as one of that sex: as it was, if all of it
// is one (nothing made over at random, only what a woman's or a man's face
// can't have put right).
const asOf = (face: FaceConfig, female: boolean): FaceConfig => {
	const real = Math.random;
	Math.random = () => 0.99;
	try {
		return generate(undefined, {
			gender: female ? "female" : "male",
			relative: face,
		});
	} finally {
		Math.random = real;
	}
};

describe("his family looking like his family", () => {
	test("the same people every time", () => {
		const kid = him(5);
		for (const who of WHO) {
			assert.deepEqual(kinFace(kid, who, "5"), kinFace(kid, who, "5"));
		}
		assert.notDeepEqual(
			kinFace(kid, "sister", "5", 1),
			kinFace(kid, "sister", "5", 2),
		);
	});

	test("his skin, a shade either way at most; his hair's color, or grayer", () => {
		for (let pid = 1; pid < 120; pid++) {
			const kid = him(pid);
			const skin = kid.face.body.color;
			for (const who of WHO) {
				const face = kinFace(kid, who, String(pid));
				const far = who === "mom" || who === "dad" ? 1 : 2;
				assert.isAtMost(
					apart(face.body.color, skin),
					Math.max(
						apart(shadeOf(skin, far), skin),
						apart(shadeOf(skin, -far), skin),
					) + 1,
					`${who} of ${pid}`,
				);
				// (Nobody of another family's coloring - the palettes of faces.js
				// are a good deal further apart than a shade.)
				if (who === "brother" || who === "sister") {
					assert.strictEqual(face.hair.color, kid.face.hair.color);
				}
				assert.strictEqual(face.accessories.id, "none");
			}
		}
	});

	test("some of his features each - more than a stranger has; his mother and father not each other's", () => {
		let kin = 0;
		let strangers = 0;
		let parents = 0;
		let n = 0;
		for (let pid = 1; pid < 200; pid++) {
			const kid = him(pid);
			const mom = kinFace(kid, "mom", String(pid));
			const dad = kinFace(kid, "dad", String(pid));
			const brother = kinFace(kid, "brother", String(pid));
			kin +=
				shared(mom, kid.face) +
				shared(dad, kid.face) +
				shared(brother, kid.face);
			strangers +=
				shared(faceFor(`a|${pid}`, true, kid.race), kid.face) +
				shared(faceFor(`b|${pid}`, false, kid.race), kid.face) +
				shared(faceFor(`c|${pid}`, false, kid.race), kid.face);
			// Between the two of them, most of him.
			const either = FEATURES.filter(
				(f) => mom[f].id === kid.face[f].id || dad[f].id === kid.face[f].id,
			).length;
			assert.isAtLeast(either, 3, `pick ${pid}`);
			parents += either;
			n++;
			assert.isAtLeast(shared(dad, kid.face), 1, `father of ${pid}`);
			assert.isAtLeast(shared(brother, kid.face), 2, `brother of ${pid}`);
		}
		assert.isAbove(kin / n, 8);
		assert.isBelow(strangers / n, 2);
		assert.isAbove(parents / n, 5);
	});

	test("a woman's face a woman's, a man's a man's - nothing faces.js would not draw", () => {
		for (let pid = 1; pid < 150; pid++) {
			const kid = him(pid);
			for (const who of WHO) {
				const face = kinFace(kid, who, String(pid));
				const fit = asOf(face, isFemale(who));
				for (const f of [
					...FEATURES,
					"eyeLine",
					"smileLine",
					"miscLine",
				] as const) {
					assert.strictEqual(fit[f].id, face[f].id, `${who} of ${pid}: ${f}`);
				}
				assert.strictEqual(fit.ear.size, face.ear.size);
				assert.strictEqual(fit.nose.size, face.nose.size);
				assert.strictEqual(fit.smileLine.size, face.smileLine.size);
				assert.include(svgsIndex.hair, face.hair.id);
				assert.include(svgsIndex.hairBg, face.hairBg.id);
				assert.include(svgsIndex.glasses, face.glasses.id);
				assert.isAtLeast(face.fatness, 0);
				assert.isAtMost(face.fatness, isFemale(who) ? 0.4 : 1);
			}
		}
	});

	test("the years on them: his father and grandfather grayer and more lined than his brother", () => {
		let gray = 0;
		let lined = 0;
		let young = 0;
		let heavier = 0;
		const N = 150;
		for (let pid = 1; pid <= N; pid++) {
			const kid = him(pid);
			const dad = kinFace(kid, "dad", String(pid));
			const grandpa = kinFace(kid, "grandpa", String(pid));
			const brother = kinFace(kid, "brother", String(pid));
			if (grandpa.hair.color !== kid.face.hair.color) {
				gray++;
			}
			if (dad.eyeLine.id !== "none" && dad.smileLine.id !== "none") {
				lined++;
			}
			if (brother.hair.color === kid.face.hair.color) {
				young++;
			}
			if (dad.fatness >= kid.face.fatness) {
				heavier++;
			}
		}
		assert.strictEqual(gray, N);
		assert.strictEqual(lined, N);
		assert.strictEqual(young, N);
		assert.strictEqual(heavier, N);
	});

	test("hair of his kind: a brother's never the other kind; a woman's a woman's", () => {
		let n = 0;
		let same = 0;
		let natural = 0;
		let coiled = 0;
		for (let pid = 1; pid < 400; pid++) {
			const kid = him(pid);
			const kind = hairKind(kid.face.hair.id);
			for (const who of ["mom", "sister", "aunt", "grandma"] as const) {
				const face = kinFace(kid, who, String(pid));
				const worn = /^(curly|afro2)/.test(face.hair.id);
				// Long, or - in a family of tight curls only - short and natural,
				// the rest of it behind.
				assert.isTrue(worn || /^female/.test(face.hair.id), face.hair.id);
				if (worn) {
					assert.strictEqual(kind, "coiled");
					assert.notStrictEqual(face.hairBg.id, "none");
					natural++;
				}
				if (kind === "coiled") {
					coiled++;
				}
			}
			if (kind === "cropped") {
				continue;
			}
			const k = hairKind(kinFace(kid, "brother", String(pid)).hair.id);
			assert.include(
				kind === "straight"
					? ["straight", "cropped"]
					: ["coiled", "curly", "cropped"],
				k,
				`brother of ${pid}`,
			);
			n++;
			if (k === kind) {
				same++;
			}
		}
		assert.isAbove(same / n, 0.6);
		assert.isAbove(natural / coiled, 0.15);
		assert.isBelow(natural / coiled, 0.4);
	});

	test("their build off his: a tall man's family tall", () => {
		const rng = () => 0.5;
		const tall = { hgt: 86, weight: 260 };
		const small = { hgt: 73, weight: 180 };
		for (const who of WHO) {
			const a = kinBuild(tall, who, rng);
			const b = kinBuild(small, who, rng);
			assert.isAbove(a.hgt, b.hgt, who);
			assert.isAbove(a.weight, b.weight, who);
			assert.isAtMost(a.hgt, isFemale(who) ? 73 : 82);
			assert.isAtLeast(b.hgt, isFemale(who) ? 61 : 67);
			assert.isBelow(a.hgt, tall.hgt);
		}
	});

	test("no face of his to go on: anybody of his race, as it always was", () => {
		assert.deepEqual(
			kinFace({ race: "white" }, "mom", "9", 0, "mother|9"),
			faceFor("draft|mother|9", true, "white"),
		);
		assert.deepEqual(
			kinFace(undefined, "dad", "9", 0, "father|9"),
			faceFor("draft|father|9", false),
		);
	});
});

// A LOOK AT SOME FAMILIES, not an assertion about them: a page of them - him,
// then his mother, father, brother, sister, uncle, aunt and grandparents -
// for a browser to screenshot.
//
//   KIN_OUT=/tmp/kin.html npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/draftKin.test.ts
const nodeEnv: Record<string, string | undefined> =
	(globalThis as any).process?.env ?? {};
const OUT = nodeEnv.KIN_OUT;
describe.skipIf(!OUT)("a look at some families", () => {
	test("written out", async () => {
		const { writeFileSync } = await import(("node" + ":fs") as any);
		const rows = Number(nodeEnv.KIN_ROWS ?? 12);
		const from = Number(nodeEnv.KIN_SEED ?? 1);
		let html =
			`<!doctype html><meta charset="utf-8">` +
			`<style>body{background:#1c2024;margin:0;padding:14px;` +
			`font:12px system-ui;color:#c9d1d9}table{border-collapse:collapse}` +
			`td,th{padding:2px 3px;text-align:center}th{color:#8b949e}` +
			`.f{width:92px;height:138px}.him{background:#2d333b}</style><table>`;
		html += `<tr><th>him</th>${WHO.map((w) => `<th>${w}</th>`).join("")}</tr>`;
		for (let pid = from; pid < from + rows; pid++) {
			const kid = him(pid);
			const cell = (face: FaceConfig, cls = "") =>
				`<td class="${cls}"><div class="f">${faceToSvgString(face)}</div></td>`;
			html += `<tr>${cell(kid.face, "him")}${WHO.map((w) =>
				cell(kinFace(kid, w, String(pid))),
			).join("")}</tr>`;
		}
		writeFileSync(OUT, `${html}</table>`);
	});
});
