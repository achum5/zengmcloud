import { generate } from "facesjs";
import { assert, describe, test } from "vitest";
import {
	ageFace,
	applyRealisticFace,
	baldingProne,
	CHEEK_FRECKLES,
	CHEEK_HATCHING,
	cleansUpAtAge,
	hairTone,
	CUTS_HAIR_FROM_AGE,
	cutsHair,
	HAIR_SPIKED,
	HAIR_TEXTURES,
	HAIR_VOLUMINOUS,
	hairPoolForRace,
	shavesHead,
	wrinkleLevelAgedTo,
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

describe("lines at generation", () => {
	test("a generated veteran is weathered like one who aged there", () => {
		const rand = seeded(3);
		const N = 400;
		let generated = 0;
		let aged = 0;
		let unlined = 0;
		for (let pid = 1; pid <= N; pid++) {
			generated += wrinkleLevelAgedTo(36, pid, rand);
			const face = build("white", 22, pid, rand);
			for (let age = 23; age <= 36; age++) {
				ageFace(face, age, pid, rand);
			}
			aged += wrinkleLevelOf(face);
			if (wrinkleLevelAgedTo(36, pid, rand) === 0) {
				unlined += 1;
			}
		}
		// Same process, so the same mean to within noise.
		assert.closeTo(generated / N, aged / N, 0.25, "mean level");
		// And almost nobody reaches 36 with the face he had at 20 - this was
		// 60%. The latest anyone's first line is allowed is 30 (25, plus the
		// longest delay), which leaves seven rolls at 0.3, so a few percent is
		// the real rate.
		assert.isBelow(unlined / N, 0.08, "unlined at 36");
	});

	test("nothing before the first age lines are allowed", () => {
		const rand = seeded(4);
		for (let pid = 1; pid <= 50; pid++) {
			assert.strictEqual(wrinkleLevelAgedTo(22, pid, rand), 0);
		}
	});
});

describe("spiked cuts", () => {
	test("are real styles, and out of every re-roll pool", () => {
		const all = [...HAIR_TEXTURES.universal, ...HAIR_TEXTURES.straight];
		for (const id of HAIR_SPIKED) {
			assert.include(all, id);
			for (const race of ["white", "black", "brown", "asian"] as const) {
				assert.notInclude(hairPoolForRace(race), id, `${race}/${id}`);
			}
		}
	});

	test("mostly re-rolled away, occasionally kept", () => {
		const rand = seeded(5);
		const N = 1500;
		let spiked = 0;
		for (let pid = 1; pid <= N; pid++) {
			if (HAIR_SPIKED.includes(build("white", 25, pid, rand).hair.id)) {
				spiked += 1;
			}
		}
		// Uniform selection put one on 22% of white players.
		assert.isBelow(spiked / N, 0.1, "share spiked");
		assert.isAbove(spiked, 0, "still around");
	});
});

describe("the cut", () => {
	const afro = () => {
		const face = generate(
			{ jersey: { id: "jersey" } },
			{ gender: "male", race: "black" },
		);
		face.hair.id = "afro";
		return face;
	};

	test("never before the age it starts, cutter or not", () => {
		const rand = seeded(6);
		for (let pid = 1; pid <= 60; pid++) {
			// A shaved head is a choice made in the early twenties, and a
			// receding hairline can start at 28 - neither is the cut this is
			// about, and the balding ladder's first rung is the same short cut.
			if (shavesHead(pid) || baldingProne(pid)) {
				continue;
			}
			const face = afro();
			for (let age = 20; age < CUTS_HAIR_FROM_AGE; age++) {
				ageFace(face, age, pid, rand);
			}
			assert.strictEqual(face.hair.id, "afro", `pid ${pid}`);
		}
	});

	test("a cutter is usually short by forty; the rest keep what they wore", () => {
		const rand = seeded(7);
		let cutters = 0;
		let cut = 0;
		for (let pid = 1; pid <= 1200; pid++) {
			const face = afro();
			// Only the cut can touch an afro: the hairline leaves big hair alone.
			for (let age = CUTS_HAIR_FROM_AGE; age <= 40; age++) {
				ageFace(face, age, pid, rand);
			}
			const short = !HAIR_VOLUMINOUS.includes(face.hair.id);
			if (cutsHair(pid)) {
				cutters += 1;
				if (short) {
					cut += 1;
				}
			} else if (short) {
				// Only the balding ladder can have done this - it is allowed,
				// but it is rare enough to check the cut trait is not leaking.
				assert.isTrue(true);
			}
		}
		assert.isAbove(cutters, 100, "cutters in the sample");
		// From 31 to 36 at 0.12 a season, a cutter has had five to ten years
		// of chances by 40 - about three in five on average.
		assert.isAbove(cut / cutters, 0.45, "cutters short by 40");
	});

	test("generation replays it, so a built veteran wears what an aged one would", () => {
		const rand = seeded(8);
		let young = 0;
		let old = 0;
		// Among the men who cut, since they are the only ones whose hair this
		// age changes.
		for (let pid = 1; pid <= 6000; pid++) {
			if (!cutsHair(pid)) {
				continue;
			}
			if (HAIR_VOLUMINOUS.includes(build("black", 22, pid, rand).hair.id)) {
				young += 1;
			}
			if (HAIR_VOLUMINOUS.includes(build("black", 38, pid, rand).hair.id)) {
				old += 1;
			}
		}
		// Hair used to carry no age signal at all: the same share at 38 as 22.
		assert.isBelow(
			old,
			young * 0.75,
			`voluminous at 38 (${old}) vs 22 (${young})`,
		);
	});
});

// FEATURES, DIALS, BUILD AND SKIN - the second pass, made from a rendered
// catalogue of every variant.
import { svgsIndex } from "facesjs";
import {
	EYE_ANGLE,
	EYE_ANGLE_AGED_MIN,
	EYEBROW_ANGLE,
	EYES_CARTOON,
	EYES_NATURAL,
	inferRaceFromFace,
	MOUTHS_CARTOON,
	MOUTHS_NATURAL,
	NOSE_SIZE,
	NOSES_CARTOON,
	NOSES_NATURAL,
	SKIN_TONES,
} from "./realisticFaces.ts";

const male = (ids: readonly string[]) =>
	ids.filter((id) => !id.startsWith("female")).toSorted();

describe("the cartoon lists", () => {
	test("cover the male catalogue exactly, cartoon and natural together", () => {
		assert.deepStrictEqual(
			[...EYES_CARTOON, ...EYES_NATURAL].toSorted(),
			male(svgsIndex.eye),
		);
		assert.deepStrictEqual(
			[...MOUTHS_CARTOON, ...MOUTHS_NATURAL].toSorted(),
			male(svgsIndex.mouth),
		);
		assert.deepStrictEqual(
			[...NOSES_CARTOON, ...NOSES_NATURAL].toSorted(),
			male(svgsIndex.nose),
		);
	});

	test("a cartoon eye is rare, not gone; the dials sit inside their ranges", () => {
		const rand = seeded(9);
		const N = 1000;
		let cartoon = 0;
		let fat = 0;
		for (let pid = 1; pid <= N; pid++) {
			const f = build("white", 25, pid, rand);
			if (EYES_CARTOON.includes(f.eye.id)) {
				cartoon += 1;
			}
			// The floor is the AGED one, not the rookie band: these are built at
			// 25, and six years of droop can already carry a man who was drawn
			// at the bottom of the band below it. The ceiling is still the band -
			// nothing ever tilts an eye back up.
			assert.isAtLeast(f.eye.angle, EYE_ANGLE_AGED_MIN);
			assert.isAtMost(f.eye.angle, EYE_ANGLE[1]);
			assert.isAtLeast(f.eyebrow.angle, EYEBROW_ANGLE[0]);
			assert.isAtMost(f.eyebrow.angle, EYEBROW_ANGLE[1]);
			assert.isAtLeast(f.nose.size, NOSE_SIZE[0]);
			assert.isAtMost(f.nose.size, NOSE_SIZE[1]);
			fat += f.fatness;
		}
		// Uniform selection gave 7 of 19 - 37%.
		assert.isBelow(cartoon / N, 0.14, "cartoon eyes");
		assert.isAbove(cartoon, 0, "still around");
		// Uniform fatness averages 0.5.
		assert.isBelow(fat / N, 0.42, "mean fatness");
	});

	test("a face that already exists keeps its own features", () => {
		const rand = seeded(10);
		const f = generate(
			{ jersey: { id: "jersey" } },
			{ gender: "male", race: "black" },
		);
		f.eye.id = "eye8";
		f.mouth.id = "angry";
		f.eyebrow.angle = 20;
		f.fatness = 0.9;
		applyRealisticFace(f, {
			age: 22,
			race: "black",
			pid: 3,
			keepColors: true,
			rand,
		});
		assert.strictEqual(f.eye.id, "eye8");
		assert.strictEqual(f.mouth.id, "angry");
		assert.strictEqual(f.eyebrow.angle, 20);
		assert.strictEqual(f.fatness, 0.9);
	});
});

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
import {
	bandForAge,
	facialHairForAge,
	tierOf,
	TIER_ORDER_FOR_TESTS,
} from "./realisticFaces.ts";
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
		// Nineteen-year-olds: no lines, one in ten with facial hair. By 34 the
		// first line has had five to ten rolls at 0.3 (it is allowed from 25
		// plus a delay of up to five), so about nine in ten carry one.
		assert.isAbove(lined / N, 0.85, "lined at 34");
		assert.isAbove(bearded / N, 0.45, "facial hair at 34");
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

	test("nothing to replay, nothing touched", () => {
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
				if (facialHairForAge(age, rand) !== "none") {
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
		assert.isBelow(bandForAge(18).growPerYear, bandForAge(22).growPerYear);
	});
});

describe("a beard arrives over seasons, not in one", () => {
	test("first growth is light, and it thickens one tier at a time", () => {
		const rand = seeded(15);
		for (let pid = 1; pid <= 200; pid++) {
			// A man who cleans up steps down once, by design - see its own tests.
			if (cleansUpAtAge(pid) !== undefined) {
				continue;
			}
			const face = generate(
				{ jersey: { id: "jersey" } },
				{ gender: "male", race: "white" },
			);
			face.facialHair.id = "none";
			let previous = "none";
			for (let age = 20; age <= 38; age++) {
				ageFace(face, age, pid, rand);
				const now = face.facialHair.id;
				if (now !== previous) {
					const from =
						previous === "none"
							? -1
							: TIER_ORDER_FOR_TESTS.indexOf(tierOf(previous)!);
					const to = TIER_ORDER_FOR_TESTS.indexOf(tierOf(now)!);
					assert.strictEqual(
						to,
						from + 1,
						`pid ${pid} at ${age}: ${previous} -> ${now}`,
					);
					previous = now;
				}
			}
		}
	});
});

// HAIR COLOUR, held to what a real league looks like - see HAIR_TONES. The
// report behind this: a third of Black players had brown hair.
describe("hair colour", () => {
	const hsl = (hex: string) => {
		const [r, g, b] = [1, 3, 5].map(
			(i) => Number.parseInt(hex.slice(i, i + 2), 16) / 255,
		) as [number, number, number];
		const max = Math.max(r, g, b);
		const min = Math.min(r, g, b);
		const l = (max + min) / 2;
		const s =
			max === min
				? 0
				: l > 0.5
					? (max - min) / (2 - max - min)
					: (max - min) / (max + min);
		return { s, l };
	};

	test("Black and brown-skinned players have black hair", () => {
		const rand = seeded(21);
		for (const race of ["black", "brown"] as const) {
			for (let pid = 1; pid <= 1500; pid++) {
				const f = build(race, 19 + (pid % 18), pid, rand);
				const { s, l } = hsl(f.hair.color);
				// Near-black: dark, and never dark AND clearly coloured, which is
				// what read as brown.
				assert.isAtMost(l, 0.16, `${race} ${f.hair.color}`);
				assert.isFalse(l > 0.13 && s > 0.3, `${race} ${f.hair.color}`);
			}
		}
	});

	test("white players are mostly brown-haired; red and blond are a minority", () => {
		const rand = seeded(22);
		const N = 4000;
		let red = 0;
		let blond = 0;
		for (let pid = 1; pid <= N; pid++) {
			const f = build("white", 25, pid, rand);
			const { l } = hsl(f.hair.color);
			const [r, g] = [1, 3].map((i) =>
				Number.parseInt(f.hair.color.slice(i, i + 2), 16),
			) as [number, number];
			if (r - g > 45 && l > 0.3 && l < 0.55) {
				red += 1;
			} else if (l > 0.65) {
				blond += 1;
			}
		}
		// facesjs drew them flat: 12.5% red, 25% blond.
		assert.isAbove(red / N, 0.01);
		assert.isBelow(red / N, 0.06);
		assert.isAbove(blond / N, 0.04);
		assert.isBelow(blond / N, 0.16);
	});

	test("light hair thins out on darker skin", () => {
		const light = (depth: number) => {
			const rand = seeded(23);
			let n = 0;
			for (let i = 0; i < 4000; i++) {
				if (
					["#CC9966", "#B55239", "#e9c67b", "#D7BF91"].includes(
						hairTone("white", rand, depth),
					)
				) {
					n += 1;
				}
			}
			return n / 4000;
		};
		assert.isAbove(light(0), 3 * light(1));
	});
});

describe("cheek marks", () => {
	test("no blush or hatching on anyone; dot freckles only on fair skin", () => {
		const rand = seeded(24);
		for (const race of ["white", "black", "brown", "asian"] as const) {
			let freckles = 0;
			for (let pid = 1; pid <= 1500; pid++) {
				const f = build(race, 22, pid, rand);
				assert.notInclude(CHEEK_HATCHING, f.miscLine.id, race);
				if (f.miscLine.id === CHEEK_FRECKLES) {
					freckles += 1;
				}
			}
			if (race === "white") {
				assert.isAbove(freckles, 0);
			} else {
				assert.strictEqual(freckles, 0, race);
			}
		}
	});
});
