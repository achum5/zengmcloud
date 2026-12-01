import { assert, beforeAll, describe, test } from "vitest";
import { CARD_TIERS } from "./cardTiers.ts";
import {
	cardText,
	cardTextShown,
	importedForSeason,
	parseCardTemplates,
	teamCSS,
	type CardSubject,
	type CardTemplate,
} from "./cardTemplate.ts";
import { DEFAULT_CARD_TEMPLATES } from "./cardTemplateDefaults.ts";

const subject: CardSubject = {
	pid: 7,
	season: 2016,
	first: "Theo",
	last: "Marchetti",
	pos: "SF",
	jerseyNumber: "23",
	hgt: 79,
	weight: 220,
	team: {
		region: "Kansas City",
		name: "Sailors",
		abbrev: "KC",
		colors: ["#123456", "#f0c000", "#ffffff"],
	},
	ovr: 60,
	pot: 65,
	ratings: {},
	rows: [],
	facts: [],
	rookie: true,
	look: {},
	draft: { year: 2015, round: 0, pick: 0 },
};

describe("card text", () => {
	test("tokens fill in", () => {
		assert.strictEqual(
			cardText("{name} · {abbrev} · {rc}", subject),
			"Theo Marchetti · KC · RC",
		);
		assert.strictEqual(cardText("{drafted}", subject), "Undrafted");
		assert.strictEqual(
			cardText("{drafted}", {
				...subject,
				draft: { year: 2015, round: 1, pick: 4 },
			}),
			"Drafted 2015, Rd 1, Pick 4",
		);
	});

	test("hidden ratings leave out every line that tells them", () => {
		const hidden = { ...subject, ratingsHidden: true };
		assert.isFalse(cardTextShown("OVR {ovr} · POT {pot}", hidden));
		assert.isFalse(cardTextShown("Pot {pot}", hidden));
		assert.isTrue(cardTextShown("OVR {ovr} · POT {pot}", subject));
		assert.isTrue(cardTextShown("{name}", hidden));
	});

	test("tier and foil colors on numbered cards only", () => {
		const css = "border: tier(#000); color: foil(#fff); background: team1";
		assert.strictEqual(
			teamCSS(css, subject.team.colors),
			"border: #000; color: #fff; background: #f0c000",
		);
		assert.strictEqual(
			teamCSS(css, subject.team.colors, "#121212", "#d4d9dd"),
			"border: #121212; color: #d4d9dd; background: #f0c000",
		);
	});
});

describe("imported designs", () => {
	const design = (id: string, seasons?: CardTemplate["seasons"]) => ({
		...DEFAULT_CARD_TEMPLATES[0]!,
		id,
		name: id,
		seasons,
	});

	test("the default designs pass the import check", () => {
		const result = parseCardTemplates(structuredClone(DEFAULT_CARD_TEMPLATES));
		assert.notStrictEqual(typeof result, "string", String(result));
	});

	test("a design can place the foil and say how glossy it is", () => {
		const front = {
			pieces: [{ show: "foil", x: 0, y: 0, w: 250, h: 350 }],
		};
		assert.notStrictEqual(
			typeof parseCardTemplates({ ...design("a"), front, gloss: 0.3 }),
			"string",
		);
		assert.include(
			parseCardTemplates({ ...design("a"), gloss: 2 }) as string,
			"gloss",
		);
	});

	test("one design or a list; problems name the design", () => {
		assert.strictEqual(
			(parseCardTemplates(design("a")) as CardTemplate[]).length,
			1,
		);
		assert.include(
			parseCardTemplates([
				design("a"),
				{ ...design("b"), width: -1 },
			]) as string,
			`"b"`,
		);
		assert.include(
			parseCardTemplates([design("a"), design("a")]) as string,
			"id",
		);
		assert.include(
			parseCardTemplates({
				...design("a"),
				seasons: { from: "1990" },
			}) as string,
			"seasons",
		);
	});

	test("used for the seasons they name", () => {
		const imported = [
			design("old", { to: 1988 }),
			design("now", { from: 2019 }),
		];
		assert.strictEqual(importedForSeason(imported, 1980, 1)?.id, "old");
		assert.strictEqual(importedForSeason(imported, 2000, 1), undefined);
		assert.strictEqual(importedForSeason(imported, 2020, 1)?.id, "now");
	});

	test("where several fit, the pick is the same every time", () => {
		const imported = [design("a"), design("b"), design("c")];
		const picks = new Set<string>();
		for (let pid = 0; pid < 50; pid++) {
			const pick = importedForSeason(imported, 2000, pid)!.id;
			assert.strictEqual(importedForSeason(imported, 2000, pid)!.id, pick);
			picks.add(pick);
		}
		assert.strictEqual(picks.size, 3);
	});
});

describe("rendered pictures", () => {
	let exists: (url: string) => boolean;
	beforeAll(async () => {
		const importNode = (name: string) => import(/* @vite-ignore */ name);
		const fs = await importNode("node:fs");
		exists = (url) =>
			fs.existsSync(new URL(`../../public${url}`, import.meta.url));
	});

	test("every picture a default design draws is there, small copy too", () => {
		for (const template of DEFAULT_CARD_TEMPLATES) {
			for (const piece of [...template.front.pieces, ...template.back.pieces]) {
				for (const url of [piece.src, piece.small]) {
					if (url !== undefined) {
						assert.isTrue(exists(url), url);
					}
				}
			}
		}
	});

	test("every shiny version has its foil, lit from three sides", () => {
		const shiny = CARD_TIERS.map((tier) => tier.id).filter(
			(id) => id !== "base",
		);
		for (const id of [...shiny, "insert"]) {
			for (const file of ["l", "c", "r", "c-s"]) {
				const url = `/img/cards/foil/${id}-${file}.webp`;
				assert.isTrue(exists(url), url);
			}
		}
	});

	test("every default design places the foil itself", () => {
		for (const template of DEFAULT_CARD_TEMPLATES) {
			assert.isTrue(
				template.front.pieces.some((piece) => piece.show === "foil"),
				template.id,
			);
		}
	});
});
