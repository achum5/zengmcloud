import { assert, describe, test } from "vitest";
import { svgsIndex } from "facesjs";
import type { FaceConfig } from "facesjs";
import { resetG } from "../../test/helpers.ts";
import { g } from "./index.ts";
import { generateFace } from "./face.ts";
import { mulberry32 } from "../../common/sportsbookOdds.ts";
import {
	ageFace,
	applyRealisticFace,
	applyWrinkles,
	baldingOnsetAge,
	baldingProne,
	hairlineGone,
	HAIR_RECEDING,
	cutsHair,
	BALDING_ONSET_MIN_AGE,
	inferRaceFromFace,
	MAX_WRINKLE_LEVEL,
	FACIAL_HAIR_TIERS,
	HAIR_BALD,
	HAIR_THINNING,
	jitterColor,
	tierOf,
	shavesHead,
	shavesHeadAtAge,
	familySeed,
	fatnessGainByAge,
	HAIR_VOLUMINOUS,
	SHAVES_HEAD_SHARE,
	SHAVES_HEAD_FROM_AGE,
	SHAVES_HEAD_SPREAD,
	BALDING_PRONE_SHARE,
	applyFaceAgingHistory,
} from "./realisticFaces.ts";

// A deterministic stand-in for Math.random, so every probabilistic branch can
// be driven to the exact case under test.
const fixed = (value: number) => () => value;
const sequence = (values: number[]) => {
	let i = 0;
	return () => values[i++ % values.length]!;
};

const face = (overrides: Record<string, any> = {}) =>
	({
		smileLine: { id: "none", size: 1 },
		eyeLine: { id: "none" },
		miscLine: { id: "none" },
		facialHair: { id: "none" },
		hair: { id: "short", color: "#272421", flip: false },
		hairBg: { id: "none" },
		head: { id: "head1", shave: "rgba(0,0,0,0)" },
		fatness: 0.4,
		glasses: { id: "none" },
		body: { id: "body", color: "#ad6453", size: 1 },
		...overrides,
	}) as unknown as FaceConfig;

describe("style groups", () => {
	test("cover every facesjs style exactly once", () => {
		// The groups were assigned by rendering all 83 styles and looking at
		// them. If facesjs ever adds or renames one, it must be classified
		// rather than silently dropping out of circulation - so this fails
		// loudly on a library upgrade.
		const grouped = Object.values(FACIAL_HAIR_TIERS).flat();
		assert.strictEqual(
			new Set(grouped).size,
			grouped.length,
			"a style is in two groups",
		);
		assert.deepStrictEqual(
			[...grouped, "none"].toSorted(),
			[...svgsIndex.facialHair].toSorted(),
		);
	});

	test("the balding hairstyles exist in facesjs", () => {
		assert.include(svgsIndex.hair, HAIR_THINNING);
		assert.include(svgsIndex.hair, HAIR_BALD);
	});
});

describe("applyRealisticFace", () => {
	// A RECEDING hairline is age. A SHAVED head is a haircut, and forcing it off
	// young players meant nobody in the league could turn up with the most
	// recognisable look in basketball until his late twenties.
	test("a prospect never has a receding hairline, even if the generator said so", () => {
		const f = face({
			hair: { id: HAIR_THINNING, color: "#272421", flip: false },
		});
		applyRealisticFace(f, { age: 19, rand: fixed(0.99) });
		assert.notStrictEqual(f.hair.id, HAIR_THINNING);
	});

	test("an older player can be balding", () => {
		const f = face();
		// Past this player's own onset age, which is what gates it now.
		applyRealisticFace(f, {
			age: baldingOnsetAge(undefined) + 4,
			keepFeatures: true,
			rand: fixed(0.001),
		});
		assert.strictEqual(f.hair.id, HAIR_BALD);
	});

	// THE FIELD REPORT: horseshoes on twenty-six-year-olds. Nothing may take a
	// hairline before the player's own onset, whichever way the roll lands and
	// whatever facesjs handed over.
	test("nobody is balding before his onset age, however the roll lands", () => {
		for (let pid = 0; pid < 200; pid++) {
			for (let age = 19; age < baldingOnsetAge(pid); age++) {
				const f = face({
					hair: { id: HAIR_THINNING, color: "#272421", flip: false },
				});
				applyRealisticFace(f, { age, pid, rand: fixed(0.001) });
				assert.notStrictEqual(
					f.hair.id,
					HAIR_THINNING,
					`pid ${pid} is receding at ${age}, before his onset of ${baldingOnsetAge(pid)}`,
				);
			}
		}
	});

	test("and no season of aging can take one early either", () => {
		for (let pid = 0; pid < 200; pid++) {
			const f = face();
			for (let age = 20; age < baldingOnsetAge(pid); age++) {
				// The most generous roll there is, every season.
				ageFace(f, age, pid, fixed(0.0001));
			}
			// A RECEDING hairline is the thing that must not happen early. A bare
			// scalp is not: HAIR_BALD is also the shaved head, which a tenth of
			// the league takes on somewhere in its early twenties by choice (see
			// shavesHeadAtAge), and shaving is not losing.
			assert.notStrictEqual(
				f.hair.id,
				HAIR_THINNING,
				`pid ${pid} is receding at ${baldingOnsetAge(pid) - 1}, before his onset of ${baldingOnsetAge(pid)}`,
			);
			if (!shavesHead(pid)) {
				assert.notStrictEqual(
					f.hair.id,
					HAIR_BALD,
					`pid ${pid} lost his hair before his onset of ${baldingOnsetAge(pid)}`,
				);
			}
		}
	});

	test("colors are nudged but stay recognizably the same shade", () => {
		const f = face();
		applyRealisticFace(f, { age: 25, rand: fixed(0.9) });
		assert.notStrictEqual(f.body.color, "#ad6453");
		// Same hue family - a jitter, not a recolor.
		const [r, g, b] = [1, 3, 5].map((i) =>
			Number.parseInt(f.body.color.slice(i, i + 2), 16),
		);
		assert.isAbove(r!, g!);
		assert.isAbove(g!, b!);
	});
});

describe("jitterColor", () => {
	test("leaves anything that is not a plain hex color alone", () => {
		assert.strictEqual(jitterColor("none", Math.random, 0.1), "none");
	});

	test("stays inside the byte range at the extremes", () => {
		assert.strictEqual(jitterColor("#ffffff", fixed(1), 0.5), "#ffffff");
		assert.strictEqual(jitterColor("#000000", fixed(0), 0.5), "#000000");
	});
});

describe("ageFace", () => {
	// Aging used to fire at three fixed ages, so a career was three jumps and
	// anyone past the last one never changed again. It now rolls every
	// preseason, which spreads change across a career - and, crucially, is
	// gated on a per-player trait so it does not happen to everyone.

	// Prone AND starting at the earliest age anyone does, so a test can name an
	// age that is past his onset without knowing which one he drew. Every
	// player has his own now - see baldingOnsetAge.
	const proneToBald = (() => {
		for (let pid = 0; pid < 5000; pid++) {
			if (
				baldingProne(pid) &&
				hairlineGone(pid) === HAIR_BALD &&
				baldingOnsetAge(pid) === BALDING_ONSET_MIN_AGE
			) {
				return pid;
			}
		}
		throw new Error("no early balding-prone pid found");
	})();

	// Not prone to losing it AND not one of the players who shaves it off, so
	// the only thing that could change his hair is the balding ladder.
	const keepsHisHair = (() => {
		for (let pid = 0; pid < 500; pid++) {
			if (!baldingProne(pid) && !shavesHead(pid)) {
				return pid;
			}
		}
		throw new Error("no pid found who keeps his hair");
	})();

	test("a player who was never going to lose it keeps it at any age", () => {
		// The reported gap: some players still have their hair in their 30s.
		// Even with the roll forced to always succeed, this one never balds.
		const f = face();
		for (let age = 19; age <= 40; age++) {
			ageFace(f, age, keepsHisHair, fixed(0));
		}
		assert.strictEqual(f.hair.id, "short");
	});

	test("a susceptible player can lose it, and it stays lost", () => {
		const f = face();
		ageFace(f, baldingOnsetAge(proneToBald), proneToBald, fixed(0.001));
		assert.strictEqual(f.hair.id, HAIR_BALD);
		// Already gone: it stays gone, however the roll lands.
		for (const age of [33, 34]) {
			ageFace(f, age, proneToBald, fixed(0.001));
			assert.strictEqual(f.hair.id, HAIR_BALD);
		}
	});

	test("no hairline loss before the twenties bands, even when susceptible", () => {
		const f = face();
		ageFace(f, 20, proneToBald, fixed(0));
		assert.strictEqual(f.hair.id, "short");
	});

	test("it can still change past the old last threshold", () => {
		// The old three-threshold scheme froze a 32-year-old forever.
		const f = face();
		ageFace(f, 36, proneToBald, fixed(0.001));
		assert.strictEqual(f.hair.id, HAIR_BALD);
	});

	test("a typical season changes nothing", () => {
		// Rolling every year only works if most years are quiet, or a player
		// would be unrecognisable from one season to the next.
		let changed = 0;
		for (let pid = 0; pid < 300; pid++) {
			const f = face();
			if (ageFace(f, 28, pid)) {
				changed += 1;
			}
		}
		// Wrinkles advance more often than hair does, but a line step is a
		// subtle thing - the bar is that most seasons still change nothing.
		assert.isBelow(changed, 150, `${changed}/300 changed in one season`);
	});
});

describe("generateFace plumbing", () => {
	// g.get throws on an attribute it doesn't know about, so a missing entry
	// anywhere in the chain would crash every player generation rather than
	// fail quietly.
	test("on by default, and generation works with it on", () => {
		resetG();
		assert.strictEqual(g.get("realisticFaces"), true);
		assert.doesNotThrow(() => generateFace({ age: 19 }));
	});

	test("with it on, a draft class has no period styles and nobody balding", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		let heavy = 0;
		for (let i = 0; i < 400; i++) {
			const face = generateFace({ age: 19 + (i % 4), pid: 1000 + i });
			const tier = tierOf(face.facialHair.id);
			assert.notStrictEqual(tier, "period", face.facialHair.id);
			if (tier === "heavy") {
				heavy += 1;
			}
			// A shaved head is allowed at this age; a receding one is not.
			assert.notStrictEqual(face.hair.id, HAIR_THINNING);
		}
		// A few prospects already wear a full beard - not every class is
		// baby-faced - but only a few.
		assert.isBelow(heavy / 400, 0.15);
	});
});

describe("inferRaceFromFace", () => {
	test("reads a palette skin color back to its race", () => {
		// Existing players do not store a race, so the retroactive pass has to
		// recover it from the one durable trace.
		const cases = [
			["#f2d6cb", "white"],
			["#eab687", "asian"],
			["#a67358", "brown"],
			["#5c3937", "black"],
		] as const;
		for (const [color, race] of cases) {
			assert.strictEqual(
				inferRaceFromFace({ body: { color } } as any),
				race,
				color,
			);
		}
	});

	test("a jittered color still lands on its own palette", () => {
		// Generation nudges skin lightness, so the stored color is never an
		// exact palette entry.
		assert.strictEqual(
			inferRaceFromFace({ body: { color: "#5b3836" } } as any),
			"black",
		);
	});

	test("no usable color, no guess", () => {
		assert.isUndefined(inferRaceFromFace({} as any));
		assert.isUndefined(inferRaceFromFace({ body: { color: "red" } } as any));
	});
});

// NOBODY WEARS A HORSESHOE. facesjs's only rung between a full head and none
// is `short-bald`, and on a basketball player it read as an old man every time
// - the league's real balding players shave it. So aging goes from short
// straight to a shaved head, generation never keeps the horseshoe facesjs
// draws on its own, and a face that already has one is taken the rest of the
// way rather than stranded on it.
describe("nobody wears a horseshoe", () => {
	const prone = (() => {
		for (let pid = 0; pid < 500; pid++) {
			if (
				baldingProne(pid) &&
				!shavesHead(pid) &&
				!cutsHair(pid) &&
				baldingOnsetAge(pid) <= 33 &&
				hairlineGone(pid) === HAIR_BALD
			) {
				return pid;
			}
		}
		throw new Error("none found");
	})();

	test("a whole league of careers never grows one", () => {
		const realRandom = Math.random;
		try {
			Math.random = mulberry32(777);
			for (let i = 0; i < 1500; i++) {
				const pid = i * 7 + 3;
				const f = generateFace();
				applyFaceAgingHistory({
					face: f,
					rookieAge: 20,
					currentAge: 40,
					pid,
					rand: Math.random,
					onChange: () => {
						assert.notStrictEqual(f.hair.id, HAIR_THINNING, `pid ${pid}`);
					},
				});
				assert.notStrictEqual(f.hair.id, HAIR_THINNING, `pid ${pid}`);
			}
		} finally {
			Math.random = realRandom;
		}
	});

	test("the one facesjs draws becomes a real haircut, at any age", () => {
		for (const age of [19, 25, 30, 36, 40]) {
			for (const roll of [0.001, 0.5, 0.99]) {
				const f = face({
					hair: { id: HAIR_THINNING, color: "#272421", flip: false },
				});
				applyRealisticFace(f, { age, rand: fixed(roll) });
				assert.notStrictEqual(f.hair.id, HAIR_THINNING, `${age} ${roll}`);
			}
		}
	});

	test("a face that already has one goes the rest of the way", () => {
		const f = face({
			hair: { id: HAIR_THINNING, color: "#272421", flip: false },
		});
		ageFace(f, 33, prone, fixed(0.001));
		assert.strictEqual(f.hair.id, HAIR_BALD);
	});

	test("and losing it is still the exception in any one season", () => {
		let lost = 0;
		const rand = mulberry32(31);
		for (let trial = 0; trial < 4000; trial++) {
			const f = face();
			ageFace(f, 33, prone, rand);
			if (f.hair.id === HAIR_BALD) {
				lost += 1;
			}
		}
		assert.isAbove(lost, 0);
		assert.isBelow(lost / 4000, 0.15, `${lost}/4000 in one season`);
	});
});

describe("replaying a career that already happened", () => {
	// applyFaceAgingToLeague starts from the face the player already has. If
	// that pass re-coloured him, running it twice would move him further from
	// himself each time - and would drift a father and son apart independently,
	// undoing the resemblance the relative code goes to trouble to keep.
	test("aging an existing league leaves his colours alone", () => {
		const before = face();
		before.body.color = "#ad6453";
		before.hair.color = "#272421";
		applyFaceAgingHistory({
			face: before,
			rookieAge: 19,
			currentAge: 27,
			pid: 3,
			race: "black",
			rand: fixed(0.5),
		});
		assert.strictEqual(before.body.color, "#ad6453");
		assert.strictEqual(before.hair.color, "#272421");
	});

	test("two runs produce the same man", () => {
		const run = () => {
			const f = face();
			f.body.color = "#ad6453";
			f.hair.color = "#272421";
			applyFaceAgingHistory({
				face: f,
				rookieAge: 19,
				currentAge: 34,
				pid: 11,
				race: "black",
				rand: fixed(0.5),
			});
			return f;
		};
		const first = run();
		const second = run();
		applyFaceAgingHistory({
			face: first,
			rookieAge: 19,
			currentAge: 34,
			pid: 11,
			race: "black",
			rand: fixed(0.5),
		});
		assert.strictEqual(first.body.color, second.body.color);
	});
});

describe("a shaved head", () => {
	const shaver = (() => {
		for (let pid = 0; pid < 500; pid++) {
			if (shavesHead(pid)) {
				return pid;
			}
		}
		throw new Error("no head-shaving pid found");
	})();

	// A few in a hundred. At one in ten from 21, a tenth of the league's
	// 26-year-olds were shaved where the real league's under-30s are one in
	// fifty - facesjs's own `bald` draws already cover the young ones.
	test("a few players in a hundred, and always the same ones", () => {
		let count = 0;
		for (let pid = 0; pid < 4000; pid++) {
			if (shavesHead(pid)) {
				count += 1;
			}
			assert.strictEqual(shavesHead(pid), shavesHead(pid));
		}
		assert.closeTo(count / 4000, SHAVES_HEAD_SHARE, 0.01);
		assert.isBelow(SHAVES_HEAD_SHARE, 0.05);
	});

	test("he does it at his own age, and it sticks", () => {
		const age = shavesHeadAtAge(shaver);
		assert.isAtLeast(age, SHAVES_HEAD_FROM_AGE);
		assert.isAtMost(age, SHAVES_HEAD_FROM_AGE + SHAVES_HEAD_SPREAD);

		const f = face();
		ageFace(f, age - 1, shaver, fixed(0.99));
		assert.strictEqual(f.hair.id, "short");
		ageFace(f, age, shaver, fixed(0.99));
		assert.strictEqual(f.hair.id, HAIR_BALD);
		for (let a = age + 1; a <= 40; a++) {
			ageFace(f, a, shaver, fixed(0.99));
			assert.strictEqual(f.hair.id, HAIR_BALD);
		}
	});

	// Long hair hanging off the back of a head with none on top is the one
	// combination facesjs will draw and no head has ever worn.
	test("shaving clears anything hanging off the back of the head", () => {
		const f = face();
		f.hairBg.id = "longHair";
		ageFace(f, shavesHeadAtAge(shaver), shaver, fixed(0.99));
		assert.strictEqual(f.hairBg.id, "none");
	});

	test("a shaved scalp gets a shadow, so it reads as shaved and not hairless", () => {
		const f = face();
		f.head.shave = "rgba(0,0,0,0)";
		ageFace(f, shavesHeadAtAge(shaver), shaver, fixed(0.99));
		assert.notStrictEqual(f.head.shave, "rgba(0,0,0,0)");
	});
});

describe("the balding ladder", () => {
	const proneNoShave = (() => {
		for (let pid = 0; pid < 500; pid++) {
			if (
				baldingProne(pid) &&
				!shavesHead(pid) &&
				!cutsHair(pid) &&
				hairlineGone(pid) === HAIR_BALD &&
				baldingOnsetAge(pid) <= 34
			) {
				return pid;
			}
		}
		throw new Error("no prone, non-shaving pid found");
	})();

	test("the voluminous styles are real facesjs hair", () => {
		for (const id of HAIR_VOLUMINOUS) {
			assert.include(svgsIndex.hair, id, id);
		}
	});

	// Big hair is left alone. Dreads to a bare scalp in one preseason reads as
	// a glitch, and cutting them back one season and shaving the next was two
	// changes of hair that read as a different man.
	test("big hair is never taken by the hairline", () => {
		for (const id of ["afro", "dreads", "longHair", "high"]) {
			const f = face({ hair: { id, color: "#272421", flip: false } });
			for (let age = 34; age <= 40; age++) {
				ageFace(f, age, proneNoShave, fixed(0.001));
			}
			assert.strictEqual(f.hair.id, id, id);
		}
	});

	// Short hair goes in one step, straight to the razor.
	test("short hair goes to a shaved head in one step", () => {
		const f = face();
		ageFace(f, 34, proneNoShave, fixed(0.001));
		assert.strictEqual(f.hair.id, HAIR_BALD);
	});

	// A few keep what is left: back at the temples, and there it stays.
	test("a few men's hairlines go back and stay there", () => {
		let few = 0;
		let all = 0;
		for (let pid = 0; pid < 4000; pid++) {
			if (!baldingProne(pid) || shavesHead(pid) || cutsHair(pid)) {
				continue;
			}
			const f = face();
			for (let age = 19; age <= 40; age++) {
				ageFace(f, age, pid, fixed(0.001));
			}
			all += 1;
			few += f.hair.id === HAIR_RECEDING ? 1 : 0;
		}
		assert.closeTo(few / all, 0.25, 0.06);
	});

	test("losing it clears the hair behind it too", () => {
		const f = face();
		f.hairBg.id = "longHair";
		ageFace(f, 34, proneNoShave, fixed(0.001));
		assert.strictEqual(f.hair.id, HAIR_BALD);
		assert.strictEqual(f.hairBg.id, "none");
	});
});

describe("baldness in families", () => {
	test("everyone in a family reads the same seed, whoever you ask", () => {
		const father = 40;
		const sons = [91, 12, 77];
		assert.strictEqual(
			familySeed(
				father,
				sons.map((pid) => ({ pid })),
			),
			12,
		);
		assert.strictEqual(
			familySeed(91, [{ pid: father }, { pid: 12 }, { pid: 77 }]),
			12,
		);
		assert.strictEqual(familySeed(12, [{ pid: father }]), 12);
	});

	test("a player with nobody in the league is judged on his own", () => {
		assert.isUndefined(familySeed(7, []));
		assert.isUndefined(familySeed(7, undefined));
		assert.isUndefined(familySeed(undefined, [{ pid: 1 }]));
		for (let pid = 0; pid < 200; pid++) {
			assert.strictEqual(baldingProne(pid, pid), baldingProne(pid));
		}
	});

	// Heritable, not deterministic: plenty of sons of bald men keep their hair.
	test("a family that loses its hair passes that on without settling it", () => {
		let inProne = 0;
		let inProneTotal = 0;
		let outProne = 0;
		let outProneTotal = 0;
		for (let seed = 0; seed < 60; seed++) {
			const familyProne = baldingProne(seed, seed);
			for (let pid = 1000; pid < 1060; pid++) {
				const prone = baldingProne(pid, seed);
				if (familyProne) {
					inProneTotal += 1;
					if (prone) {
						inProne += 1;
					}
				} else {
					outProneTotal += 1;
					if (prone) {
						outProne += 1;
					}
				}
			}
		}
		const inRate = inProne / inProneTotal;
		const outRate = outProne / outProneTotal;
		assert.isAbove(inRate, 0.6, `${inRate}`);
		assert.isBelow(inRate, 0.95, `${inRate}`);
		assert.isBelow(outRate, 0.3, `${outRate}`);
		// And the league-wide rate is left where it was.
		const overall = (inProne + outProne) / (inProneTotal + outProneTotal);
		assert.closeTo(overall, BALDING_PRONE_SHARE, 0.08);
	});
});

describe("filling out", () => {
	test("nothing happens to a young player, and it only goes one way", () => {
		assert.strictEqual(fatnessGainByAge(19), 0);
		assert.strictEqual(fatnessGainByAge(27), 0);
		assert.isAbove(fatnessGainByAge(38), fatnessGainByAge(30));
		let previous = 0;
		for (let age = 19; age <= 45; age++) {
			const gain = fatnessGainByAge(age);
			assert.isAtLeast(gain, previous);
			previous = gain;
		}
	});

	test("a career adds weight, but not a comical amount", () => {
		const f = face();
		f.fatness = 0.3;
		for (let age = 20; age <= 38; age++) {
			ageFace(f, age, 1, fixed(0.99));
		}
		assert.isAbove(f.fatness, 0.3);
		assert.isBelow(f.fatness, 0.55);
	});

	test("it never goes past what facesjs will draw", () => {
		const f = face();
		f.fatness = 0.99;
		for (let age = 20; age <= 60; age++) {
			ageFace(f, age, 1, fixed(0.99));
		}
		assert.isAtMost(f.fatness, 1);
	});
});

describe("relatives keep the family's colours", () => {
	// facesjs hands a son his father's skin and hair verbatim, and that IS the
	// resemblance. The per-player colour nudge used to pull them apart again by
	// a few points every generation - visible side by side on a roster page.
	test("a son's skin and hair are exactly his father's", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		for (let i = 0; i < 40; i++) {
			const father = generateFace({ race: "black", age: 30, pid: i });
			const son = generateFace({ relative: father, age: 20, pid: 5000 + i });
			assert.strictEqual(son.body.color, father.body.color);
			assert.strictEqual(son.hair.color, father.hair.color);
		}
	});

	test("a face drawn from scratch still gets colours of its own", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		const skins = new Set<string>();
		for (let i = 0; i < 60; i++) {
			skins.add(generateFace({ race: "black", age: 25, pid: i }).body.color);
		}
		// The whole point of the nudge: a league is not three exact colours.
		assert.isAbove(skins.size, 20);
	});

	test("a son is not born with his father's beard or hairline", () => {
		resetG();
		g.setWithoutSavingToDB("realisticFaces", true);
		for (let i = 0; i < 60; i++) {
			const father = generateFace({ race: "white", age: 36, pid: i });
			const son = generateFace({ relative: father, age: 19, pid: 6000 + i });
			assert.notStrictEqual(son.hair.id, HAIR_THINNING);
			assert.notStrictEqual(son.hair.id, HAIR_BALD);
			assert.strictEqual(son.eyeLine.id, "none");
		}
	});
});

describe("marks a face already carries", () => {
	// A face built before its player had an id - every generated player, since
	// the pid does not exist until the row is written - picks up marks from
	// nobody's style, and used to swap them for its own the first time it aged.
	test("a line style is never swapped for another", () => {
		const f = face();
		f.smileLine.id = "line4";
		f.eyeLine.id = "line2";
		applyWrinkles(f, MAX_WRINKLE_LEVEL, 7);
		assert.strictEqual(f.smileLine.id, "line4");
		assert.strictEqual(f.eyeLine.id, "line2");
	});

	test("a mark below the level is still cleared", () => {
		const f = face();
		f.smileLine.id = "line4";
		f.eyeLine.id = "line2";
		applyWrinkles(f, 0, 7);
		assert.strictEqual(f.smileLine.id, "none");
		assert.strictEqual(f.eyeLine.id, "none");
	});
});

// HOW MUCH OF THE LEAGUE ACTUALLY LOSES ITS HAIR.
//
// The per-year rates in FACE_AGE_BANDS are the only thing standing between a
// league that occasionally balds someone and a league where every veteran is
// wearing a horseshoe, and nothing else in this file would notice if they
// drifted: every other balding test forces the roll, so all of them pass at
// any rate at all. This one plays real careers at real odds.
//
// Bands are wide on purpose. The point is to catch a rate that doubled or
// went to zero, not to freeze the exact number - see the measured table on
// AgeBand.baldingPerYear for what it is now.
describe("how much of a league goes bald", () => {
	// A shaved head is NOT hair loss: facesjs draws `bald` as an ordinary style
	// at any age, and shavesHead adds more deliberately. Only a hairline that
	// receded during the replayed career counts.
	const shareWhoLostHair = (currentAge: number, n: number) => {
		const realRandom = Math.random;
		let lost = 0;
		try {
			// Seeded, so this is the same n men every run and the test cannot
			// flake on an unlucky draw.
			Math.random = mulberry32(12345);
			const rand = Math.random;
			for (let i = 0; i < n; i++) {
				const pid = i * 7 + 3;
				const f = generateFace();
				const bornBald = f.hair.id === HAIR_BALD;
				applyFaceAgingHistory({
					face: f,
					rookieAge: 20,
					currentAge,
					pid,
					rand,
				});
				if (
					f.hair.id === HAIR_THINNING ||
					f.hair.id === HAIR_RECEDING ||
					(f.hair.id === HAIR_BALD && !bornBald && !shavesHead(pid))
				) {
					lost += 1;
				}
			}
		} finally {
			Math.random = realRandom;
		}
		return lost / n;
	};

	test("a 34-year-old league has a few balding men, not a room full", () => {
		// Rare and late (the owner, 2026-11): most players finish with the hair
		// they came in with.
		const share = shareWhoLostHair(34, 3000);
		assert.isAbove(share, 0.003, `only ${(100 * share).toFixed(1)}% by 34`);
		assert.isBelow(share, 0.04, `${(100 * share).toFixed(1)}% balding by 34`);
	});

	test("and it keeps climbing to the end of a career", () => {
		const at30 = shareWhoLostHair(30, 3000);
		const at38 = shareWhoLostHair(38, 3000);
		assert.isAbove(at38, at30);
		assert.isBelow(at38, 0.1, `${(100 * at38).toFixed(1)}% balding by 38`);
	});

	test("nobody has lost a hairline before the rates start", () => {
		// The youngest band is 0 per year, so a 22-year-old who is not wearing a
		// shave by choice still has his hairline.
		assert.strictEqual(shareWhoLostHair(22, 1500), 0);
	});
});
