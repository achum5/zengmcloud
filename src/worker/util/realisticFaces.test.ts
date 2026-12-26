import { assert, describe, test, vi } from "vitest";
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
	inferRaceFromFace,
	MAX_WRINKLE_LEVEL,
	FACIAL_HAIR_TIERS,
	HAIR_BALD,
	HAIR_THINNING,
	jitterColor,
	tierOf,
	hairlineBackAt,
	HAIRLINE_FROM_AGE,
	hairPlanFor,
	HAIR_LOSS_IN_FAMILY,
	placesOf,
	familySeed,
	fatnessGainByAge,
	HAIR_VOLUMINOUS,
	applyFaceAgingHistory,
} from "./realisticFaces.ts";

// A deterministic stand-in for Math.random, so every probabilistic branch can
// be driven to the exact case under test.
const fixed = (value: number) => () => value;

const placesFor = (pid: number) => placesOf(pid, undefined, () => 0);

// The men in a crowd who shave their heads somewhere in their careers, for a
// face whose skin reads as the one above's.
const planOf = (pid: number) => hairPlanFor("black", placesFor(pid));
const shavers = Array.from({ length: 2000 }, (_, pid) => pid).filter(
	(pid) => planOf(pid).shavedAge > 20 && planOf(pid).shavedAge <= 40,
);
const keepers = Array.from({ length: 2000 }, (_, pid) => pid).filter(
	(pid) => planOf(pid).shavedAge === Infinity,
);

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
	test("a man who was never going to lose it keeps it at any age", () => {
		for (const pid of keepers.slice(0, 200)) {
			const f = face();
			for (let age = 19; age <= 40; age++) {
				ageFace(f, age, pid);
			}
			assert.strictEqual(f.hair.id, "short");
		}
	});

	test("a typical season changes nothing", () => {
		let changed = 0;
		for (let pid = 0; pid < 300; pid++) {
			const f = face();
			if (ageFace(f, 28, pid)) {
				changed += 1;
			}
		}
		assert.isBelow(changed, 150, `${changed}/300 changed in one season`);
	});
});

describe("the hairline", () => {
	test("never moves before its age, only ever goes back, and ends at a shaved head", () => {
		for (let pid = 0; pid < 500; pid++) {
			let previous = 0;
			for (let age = 19; age <= 42; age++) {
				const back = hairlineBackAt(age, "black", placesFor(pid));
				if (age <= HAIRLINE_FROM_AGE) {
					assert.strictEqual(back, 0);
				}
				assert.isAtLeast(back, previous);
				previous = back;
			}
		}
		const farthest = (pids: number[]) =>
			Math.max(
				...pids.map((pid) => hairlineBackAt(40, "black", placesFor(pid))),
			);
		assert.isAbove(farthest(shavers), farthest(keepers));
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
		ageFace(
			f,
			38,
			shavers.find((pid) => planOf(pid).shavedAge <= 40)!,
		);
		assert.strictEqual(f.hair.id, HAIR_BALD);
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
	test("he does it at his own age, and it sticks", () => {
		for (const pid of shavers.slice(0, 60)) {
			const { shavedAge } = planOf(pid);
			const f = face();
			for (let age = 20; age <= 40; age++) {
				ageFace(f, age, pid);
				assert.strictEqual(
					f.hair.id,
					age >= shavedAge ? HAIR_BALD : "short",
					`pid ${pid} at ${age}`,
				);
			}
		}
	});

	// Long hair hanging off the back of a head with none on top is the one
	// combination facesjs will draw and no head has ever worn.
	test("it clears the back of the head and leaves a shadow", () => {
		const pid = shavers[0]!;
		const f = face();
		f.hairBg.id = "longHair";
		ageFace(f, planOf(pid).shavedAge, pid);
		assert.strictEqual(f.hair.id, HAIR_BALD);
		assert.strictEqual(f.hairBg.id, "none");
		assert.notStrictEqual(f.head.shave, "rgba(0,0,0,0)");
	});

	test("the big styles are real facesjs hair", () => {
		for (const id of HAIR_VOLUMINOUS) {
			assert.include(svgsIndex.hair, id, id);
		}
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
			assert.deepStrictEqual(
				placesOf(pid, pid, () => 0),
				placesFor(pid),
			);
		}
	});

	// Heritable, not deterministic: plenty of sons of bald men keep their hair.
	test("a family that loses its hair passes that on without settling it", () => {
		let shared = 0;
		let total = 0;
		let sum = 0;
		for (let seed = 0; seed < 60; seed++) {
			const family = placesOf(seed, seed, () => 0).hairLoss;
			for (let pid = 1000; pid < 1060; pid++) {
				const { hairLoss } = placesOf(pid, seed, () => 0);
				total += 1;
				sum += hairLoss;
				shared += hairLoss === family ? 1 : 0;
			}
		}
		assert.closeTo(shared / total, HAIR_LOSS_IN_FAMILY, 0.1);
		// And the league as a whole loses as much as it would.
		assert.closeTo(sum / total, 0.5, 0.08);
	});
});

describe("filling out", () => {
	test("nothing happens to a young player, and it only goes one way", () => {
		assert.strictEqual(fatnessGainByAge(19, placesFor(1)), 0);
		assert.strictEqual(fatnessGainByAge(27, placesFor(1)), 0);
		assert.isAbove(
			fatnessGainByAge(38, placesFor(1)),
			fatnessGainByAge(30, placesFor(1)),
		);
		let previous = 0;
		for (let age = 19; age <= 45; age++) {
			const gain = fatnessGainByAge(age, placesFor(1));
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
			// (Unless he shaves it himself, this young.)
			const { shavedAge } = hairPlanFor(
				inferRaceFromFace(son),
				placesFor(6000 + i),
			);
			assert.strictEqual(son.hair.id === HAIR_BALD, shavedAge <= 19);
			assert.isUndefined(son.hair.hairline);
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

// HOW MUCH OF THE LEAGUE LOSES ITS HAIR, over real careers.
describe("how much of a league goes bald", () => {
	const shareShaved = (currentAge: number) => {
		const n = 3000;
		let lost = 0;
		vi.spyOn(Math, "random").mockImplementation(mulberry32(12345));
		for (let i = 0; i < n; i++) {
			const f = generateFace({ age: 20, pid: i });
			const before = f.hair.id;
			applyFaceAgingHistory({ face: f, rookieAge: 20, currentAge, pid: i });
			assert.notStrictEqual(f.hair.id, HAIR_THINNING);
			lost += f.hair.id === HAIR_BALD && before !== HAIR_BALD ? 1 : 0;
		}
		vi.restoreAllMocks();
		return lost / n;
	};

	test("rare in the twenties, a few in a hundred at 34, more at the end", () => {
		const at25 = shareShaved(25);
		const at34 = shareShaved(34);
		const at39 = shareShaved(39);
		assert.isBelow(at25, 0.02);
		assert.isAbove(at34, 0.03);
		assert.isAbove(at39, at34);
		assert.isBelow(at39, 0.12);
	});
});
