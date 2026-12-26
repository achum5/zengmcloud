import { generate } from "facesjs";
import { assert, describe, test } from "vitest";
import {
	ageFace,
	applyRealisticFace,
	HAIR_VOLUMINOUS,
	hairPlanFor,
	placesOf,
	REAL_FACE_TABLE,
	wrinkleLevelOf,
} from "./realisticFaces.ts";

// A FACE BUILT AT AN AGE LOOKS LIKE A FACE THAT AGED INTO IT.
//
// Generation and aging are two paths to the same age, and a league is full of
// both: the veterans a new league starts with are generated at 34, the ones
// it plays into are aged there a season at a time. When the two disagree the
// league changes character as it is played - it started a decade younger than
// it ends up - so the generated distribution is held to the aged one here.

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

const build = (
	race: "white" | "black" | "brown" | "asian",
	age: number,
	pid: number,
	rand: () => number,
) => {
	const face = generate({ jersey: { id: "jersey" } }, { gender: "male", race });
	applyRealisticFace(face, { age, race, pid, rand });
	return face;
};

const isBig = (id: string) =>
	(HAIR_VOLUMINOUS as readonly string[]).includes(id);

describe("the cut", () => {
	test("short from the season his plan says, and what he drew until then", () => {
		const rand = seeded(6);
		let cut = 0;
		for (let pid = 1; pid <= 500; pid++) {
			const face = build("black", 19, pid, rand);
			if (!isBig(face.hair.id)) {
				continue;
			}
			const drawn = face.hair.id;
			const { cutAge } = hairPlanFor(
				inferRaceFromFace(face),
				placesOf(pid, undefined, () => 0),
			);
			for (let age = 20; age <= 40; age++) {
				ageFace(face, age, pid);
				if (age < cutAge) {
					assert.strictEqual(face.hair.id, drawn, `pid ${pid} at ${age}`);
				} else {
					assert.isFalse(isBig(face.hair.id), `pid ${pid} at ${age}`);
				}
			}
			cut += cutAge <= 40 ? 1 : 0;
		}
		assert.isAbove(cut, 80);
	});

	test("a built league wears as much big hair at each age as the real one", () => {
		const rand = seeded(8);
		const N = 3000;
		const { parts, bigHair } = REAL_FACE_TABLE.races.black;
		const young = Object.entries(parts.hair).reduce(
			(sum, [id, w]) => sum + (isBig(id) ? w : 0),
			0,
		);
		for (const age of [22, 30, 38]) {
			let big = 0;
			for (let pid = 1; pid <= N; pid++) {
				if (isBig(build("black", age, pid, rand).hair.id)) {
					big += 1;
				}
			}
			assert.closeTo(
				big / N,
				young * bigHair[age - REAL_FACE_TABLE.ages[0]]!,
				0.05,
				`at ${age}`,
			);
		}
	});
});

// FEATURES, DIALS, BUILD AND SKIN - the second pass, made from a rendered
// catalogue of every variant.
import { inferRaceFromFace, SKIN_TONES } from "./realisticFaces.ts";

describe("skin across the range", () => {
	test("every anchor gets used, and the race still reads back", () => {
		const rand = seeded(11);
		for (const race of ["white", "black", "brown", "asian"] as const) {
			const nearest = new Set<number>();
			let right = 0;
			let crossed = 0;
			const N = 400;
			for (let pid = 1; pid <= N; pid++) {
				const f = build(race, 25, pid, rand);
				const read = inferRaceFromFace(f);
				if (read === race) {
					right += 1;
				}
				// The read-back only ever chooses a hair pool. White, Asian and
				// brown pools overlap, so one of those read as another costs
				// nothing; a Black face read as white or Asian would lose the
				// coiled styles, and the reverse would force them. Those are the
				// misreads that matter.
				if (
					(read === "black") !== (race === "black") &&
					race !== "brown" &&
					read !== "brown"
				) {
					crossed += 1;
				}
				// Which anchor this tone sits closest to.
				const [r, g, b] = [1, 3, 5].map((i) =>
					Number.parseInt(f.body.color.slice(i, i + 2), 16),
				) as [number, number, number];
				let best = 0;
				let bestD = Infinity;
				for (const [i, tone] of SKIN_TONES[race].entries()) {
					const [r2, g2, b2] = [1, 3, 5].map((k) =>
						Number.parseInt(tone.slice(k, k + 2), 16),
					) as [number, number, number];
					const d = (r - r2) ** 2 + (g - g2) ** 2 + (b - b2) ** 2;
					if (d < bestD) {
						bestD = d;
						best = i;
					}
				}
				nearest.add(best);
			}
			assert.strictEqual(
				nearest.size,
				SKIN_TONES[race].length,
				`${race} anchors used`,
			);
			// The ends of neighbouring ranges sit close, so one reads off now
			// and then; the retroactive pass can live with that.
			// A tan white player and a light brown one share a shade, so the
			// exact read-back is only most of the time; what cannot happen is
			// the coiled and straight pools swapping.
			assert.isAbove(right / N, 0.6, `${race} read back`);
			assert.isBelow(crossed / N, 0.02, `${race} read across the coiled line`);
		}
	});
});

// THE AGE A FACE IS BUILT AT, AND THE AGE ITS PLAYER IS.
import { facialHairForAge } from "./realisticFaces.ts";
import { catchUpFace, faceBackToAge } from "./face.ts";
import { g } from "./index.ts";
import { resetG } from "../../test/helpers.ts";

describe("catching a face up to its player's age", () => {
	test("a prospect drawn at 19 and developed to 34 looks 34", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		g.setWithoutSavingToDB("season", 2026);
		const rand = seeded(12);
		let lined = 0;
		let bearded = 0;
		const N = 300;
		for (let pid = 1; pid <= N; pid++) {
			const face = build("black", 19, pid, rand);
			// The generator's work: fifteen years of development, and the birth
			// year moved back to match.
			const p = { face, born: { year: 2026 - 34 }, pid };
			catchUpFace(p, 19);
			if (wrinkleLevelOf(face) > 0) {
				lined += 1;
			}
			if (face.facialHair.id !== "none") {
				bearded += 1;
			}
		}
		// The real faces at 34: most wear a smile line (it goes with the
		// mouth), and nearly nine in ten some facial hair.
		assert.isAbove(lined / N, 0.5, "lined at 34");
		assert.isAbove(bearded / N, 0.75, "facial hair at 34");
	});

	test("a prospect drawn years ahead is caught up to draft day", () => {
		// Nothing ages a face in the draft pool, so a class drawn three years
		// ahead has to be drawn for the day it is drafted. Ears lengthen a
		// fixed amount each season past 19, which makes the years replayed
		// countable: three of them between 19 and 22.
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		g.setWithoutSavingToDB("season", 2026);
		const now = build("black", 16, 6, seeded(15));
		// Well under the cap: the base face comes from facesjs's own
		// unseeded draw, and an ear already near EAR_SIZE_MAX stops growing
		// partway, which made this count the cap instead of the years.
		now.ear.size = 1;
		const atDraft = structuredClone(now);
		const born = { year: 2026 - 16 };
		catchUpFace({ face: now, born, pid: 6 }, 16);
		catchUpFace({ face: atDraft, born, pid: 6 }, 16, 22);
		assert.closeTo(atDraft.ear.size - now.ear.size, 3 * 0.004, 1e-9);
	});

	test("a man already dressed for his age stays as he is", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		g.setWithoutSavingToDB("season", 2026);
		const face = build("white", 19, 5, seeded(13));
		const before = JSON.stringify(face);
		catchUpFace({ face, born: { year: 2026 - 19 }, pid: 5 }, 19);
		assert.strictEqual(JSON.stringify(face), before);
	});
});

describe("a face taken back to a younger age", () => {
	// A made-up draft prospect sent to college (collegeLevel/setup.ts
	// convertMadeUpClasses) wore his draft-day face; he is drawn again at
	// his age now, and from then on ages a preseason at a time.
	test("a prospect drawn for 23 and sent back to 19 looks 19", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		const rand = seeded(16);
		const N = 400;
		const share = { drawn: 0, back: 0, nineteen: 0 };
		for (let pid = 1; pid <= N; pid++) {
			const face = build("black", 23, pid, rand);
			const colors = [face.body.color, face.hair.color, face.hair.id];
			if (face.facialHair.id !== "none") {
				share.drawn += 1;
			}
			faceBackToAge({ face, pid }, 23, 19);
			if (face.facialHair.id !== "none") {
				share.back += 1;
			}
			// His own colours and hair, whatever the years did.
			assert.deepEqual(
				[face.body.color, face.hair.color],
				colors.slice(0, 2),
				`pid ${pid}`,
			);
			if (build("black", 19, pid, rand).facialHair.id !== "none") {
				share.nineteen += 1;
			}
		}
		// As often as a 19-year-old drawn at 19, well under a 23-year-old.
		assert.closeTo(share.back / N, share.nineteen / N, 0.07);
		assert.isBelow(share.back / N, share.drawn / N - 0.1);
	});

	test("a real player, an older target or the setting off: untouched", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		const face = build("white", 22, 7, seeded(17));
		const before = JSON.stringify(face);
		faceBackToAge({ face, pid: 7, real: true }, 22, 19);
		faceBackToAge({ face, pid: 7, srID: "x" }, 22, 19);
		faceBackToAge({ face, pid: 7 }, 22, 22);
		g.setWithoutSavingToDB("realisticFaces", false);
		faceBackToAge({ face, pid: 7 }, 22, 19);
		assert.strictEqual(JSON.stringify(face), before);
	});

	test("the same face taken back twice comes out the same", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		const face = build("brown", 22, 8, seeded(18));
		const again = structuredClone(face);
		faceBackToAge({ face, pid: 8 }, 22, 19);
		faceBackToAge({ face: again, pid: 8 }, 22, 19);
		assert.deepEqual(face, again);
	});
});

describe("a draft class has age in it", () => {
	test("a 22-year-old has facial hair more often than an 18-year-old", () => {
		const rand = seeded(14);
		const share = (age: number) => {
			let n = 0;
			for (let i = 0; i < 2000; i++) {
				if (
					facialHairForAge(age, placesOf(undefined, undefined, rand)) !== "none"
				) {
					n += 1;
				}
			}
			return n / 2000;
		};
		const at18 = share(18);
		const at20 = share(20);
		const at22 = share(22);
		assert.isBelow(at18, at20);
		assert.isBelow(at20, at22);
	});
});

// HAIR COLOUR, from the real faces: the colours of a man's ancestry, from the
// lighter- or darker-skinned half of it.
describe("hair colour", () => {
	const lightness = (hex: string) => {
		const [r, g, b] = [1, 3, 5].map(
			(i) => Number.parseInt(hex.slice(i, i + 2), 16) / 255,
		) as [number, number, number];
		return (Math.max(r, g, b) + Math.min(r, g, b)) / 2;
	};

	test("Black and brown-skinned players' hair is near-black", () => {
		const rand = seeded(21);
		for (const race of ["black", "brown"] as const) {
			let dark = 0;
			const N = 1500;
			for (let pid = 1; pid <= N; pid++) {
				const f = build(race, 19 + (pid % 18), pid, rand);
				if (lightness(f.hair.color) <= 0.16) {
					dark += 1;
				}
			}
			assert.isAbove(dark / N, 0.9, race);
		}
	});

	test("white players' hair runs from black to blond, mostly brown", () => {
		const rand = seeded(22);
		const N = 3000;
		let light = 0;
		let dark = 0;
		for (let pid = 1; pid <= N; pid++) {
			const l = lightness(build("white", 25, pid, rand).hair.color);
			if (l > 0.3) {
				light += 1;
			} else if (l <= 0.16) {
				dark += 1;
			}
		}
		assert.isAbove(light / N, 0.05);
		assert.isBelow(light / N, 0.3);
		assert.isBelow(dark / N, 0.6);
	});
});
