import { assert, beforeAll, describe, test } from "vitest";
import { CARD_TIERS } from "./cardTiers.ts";
import { CARD_KINDS, cardShines } from "./cardKinds.ts";
import {
	cardText,
	cardTextShown,
	importedForSeason,
	parseCardTemplates,
	teamCSS,
	type CardPiece,
	type CardSubject,
	type CardTemplate,
} from "./cardTemplate.ts";
import {
	DEFAULT_CARD_TEMPLATES,
	templateForSeason,
} from "./cardTemplateDefaults.ts";
import { HEAD_REACH, headReaches, pictureBox } from "./cardHead.ts";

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

describe("a season's design", () => {
	test("by era, an era's designs taking turns", () => {
		assert.strictEqual(templateForSeason(1988).id, "classic");
		assert.strictEqual(templateForSeason(1987).id, "album");
		assert.strictEqual(templateForSeason(1986).id, "newsprint");
		assert.strictEqual(templateForSeason(1985).id, "classic");
		assert.strictEqual(templateForSeason(2002).id, "hardwood");
		assert.strictEqual(templateForSeason(1989).id, "zigzag");
		assert.strictEqual(templateForSeason(2018).id, "chrome");
		assert.strictEqual(templateForSeason(2003).id, "chrome");
		assert.strictEqual(templateForSeason(2026).id, "clean");
	});

	test("never the same two seasons running", () => {
		for (let season = 1940; season < 2060; season++) {
			assert.notStrictEqual(
				templateForSeason(season).id,
				templateForSeason(season + 1).id,
				String(season),
			);
		}
		for (let season = 2019; season < 2060; season++) {
			assert.strictEqual(
				templateForSeason(season).id,
				templateForSeason(season + 6).id,
			);
		}
	});

	test("every design is some season's", () => {
		const used = new Set<string>();
		for (let season = 1950; season < 2040; season++) {
			used.add(templateForSeason(season).id);
		}
		assert.deepStrictEqual(
			[...used].sort(),
			DEFAULT_CARD_TEMPLATES.map((template) => template.id).sort(),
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

// A card never prints over a player's head: not the tallest hair, not the
// longest beard (cardHead.ts has where a head can reach).
describe("the player's head", () => {
	// What a rendered picture laid over the player really paints (the rest
	// of it is clear).
	const ART: Record<string, { x: number; y: number; w: number; h: number }> = {
		// The floor and the nameplate.
		"/img/cards/hardwood/front-art.webp": { x: 0, y: 284, w: 250, h: 66 },
	};

	// The spots a piece paints, one to each card unit: its box, turned if
	// it is turned, cut to its clip if it has one. Nothing for the card's
	// own surface (a piece over the whole card: print screen, grain, light,
	// frame) or for a box that is only an outline.
	const painted = (piece: CardPiece, template: CardTemplate) => {
		let box = { x: piece.x, y: piece.y, w: piece.w, h: piece.h };
		if (piece.show === "image") {
			const art = piece.src === undefined ? undefined : ART[piece.src];
			if (art) {
				box = art;
			}
		}
		const whole =
			box.x <= 0 &&
			box.y <= 0 &&
			box.x + box.w >= template.width &&
			box.y + box.h >= template.height;
		if (whole || (piece.show === "box" && piece.background === undefined)) {
			return [];
		}
		const clip = /^polygon\((.*)\)$/
			.exec(piece.clip ?? "")?.[1]
			?.split(",")
			.map((point) =>
				point
					.trim()
					.split(/\s+/)
					.map((v) => Number.parseFloat(v) / 100),
			);
		const inside = (u: number, v: number) => {
			if (!clip) {
				return true;
			}
			let odd = false;
			for (let i = 0, j = clip.length - 1; i < clip.length; j = i++) {
				const [xi, yi] = clip[i] as [number, number];
				const [xj, yj] = clip[j] as [number, number];
				if (yi > v !== yj > v && u < ((xj - xi) * (v - yi)) / (yj - yi) + xi) {
					odd = !odd;
				}
			}
			return odd;
		};
		const turn = ((piece.rotate ?? 0) * Math.PI) / 180;
		const cx = box.x + box.w / 2;
		const cy = box.y + box.h / 2;
		const spots: [number, number][] = [];
		for (let dy = 0.5; dy < box.h; dy++) {
			for (let dx = 0.5; dx < box.w; dx++) {
				if (!inside(dx / box.w, dy / box.h)) {
					continue;
				}
				const rx = dx - box.w / 2;
				const ry = dy - box.h / 2;
				spots.push([
					cx + rx * Math.cos(turn) - ry * Math.sin(turn),
					cy + rx * Math.sin(turn) + ry * Math.cos(turn),
				]);
			}
		}
		return spots;
	};

	test("nothing a default design prints goes over it", () => {
		const over: string[] = [];
		for (const template of DEFAULT_CARD_TEMPLATES) {
			const pieces = template.front.pieces;
			const at = pieces.findIndex((piece) => piece.show === "picture");
			assert.isAtLeast(at, 0, template.id);
			const picture = pieces[at]!;
			for (const piece of pieces.slice(at + 1)) {
				const spots = painted(piece, template).filter(([x, y]) =>
					headReaches(picture, x, y),
				);
				if (spots.length > 0) {
					const [x, y] = spots[0]!.map(Math.round);
					over.push(
						`${template.id}: ${piece.show} ${piece.text ?? piece.src ?? ""} at ${piece.x},${piece.y} (first at ${x},${y}; ${spots.length} units)`,
					);
				}
			}
		}
		assert.deepStrictEqual(over, []);
	});

	test("no hair is cut off by the picture's frame or the card's edge", () => {
		for (const template of DEFAULT_CARD_TEMPLATES) {
			const picture = template.front.pieces.find(
				(piece) => piece.show === "picture",
			)!;
			// (A border would move the drawing inside the box: the frame
			// is a piece of its own.)
			assert.isUndefined(picture.border, template.id);
			const box = pictureBox(picture);
			assert.isAtLeast(box.y, Math.max(0, picture.y), template.id);
			assert.isAtLeast(box.x, Math.max(0, picture.x), template.id);
			assert.isAtMost(
				box.x + box.w,
				Math.min(template.width, picture.x + picture.w),
				template.id,
			);
			// His beard too.
			const beard =
				box.y +
				(box.h * HEAD_REACH.findLastIndex(Boolean) + box.h) / HEAD_REACH.length;
			assert.isAtMost(
				beard,
				Math.min(template.height, picture.y + picture.h),
				template.id,
			);
		}
	});

	test("the foil is behind him", () => {
		for (const template of DEFAULT_CARD_TEMPLATES) {
			const shows = template.front.pieces.map((piece) => piece.show);
			assert.isBelow(
				shows.lastIndexOf("foil"),
				shows.indexOf("picture"),
				template.id,
			);
		}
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

	test("every shiny version and kind has its foil, lit from three sides", () => {
		const shiny = [
			...CARD_TIERS.map((tier) => tier.id as string),
			...CARD_KINDS.map((kind) => kind.id as string),
		].filter(cardShines);
		for (const id of shiny) {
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
