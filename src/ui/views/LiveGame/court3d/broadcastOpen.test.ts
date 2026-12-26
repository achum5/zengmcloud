import { assert, describe, test } from "vitest";
import type { LeadInBarStyle } from "../../../../common/types.ts";
import { broadcastOpenOf, openParts, openTimes } from "./broadcastOpen.ts";

const bar = (name: string, more: Partial<LeadInBarStyle> = {}) =>
	({
		width: 1920,
		height: 1080,
		font: name,
		pieces: [
			{
				show: "box",
				x: 0,
				y: 0,
				w: 10,
				h: 10,
				in: { moves: [{ t: 0, opacity: 0 }, { t: 900 }] },
			},
		],
		...more,
	}) satisfies LeadInBarStyle;
const of = (o: Parameters<typeof broadcastOpenOf>[0]) => {
	const open = broadcastOpenOf(o);
	assert.isDefined(open);
	return openParts(open!);
};

describe("a broadcast's opening", () => {
	test("its own: the title, then its picture of the teams, as long as each says", () => {
		const parts = of({
			bars: {
				open: { title: bar("title", { ms: 3300 }), hold: bar("hold") },
			},
			bug: undefined,
		});
		assert.strictEqual(parts.title?.font, "title");
		assert.strictEqual(parts.hold.font, "hold");
		const times = openTimes(parts);
		assert.strictEqual(times.title, 3300);
		assert.strictEqual(times.shut, 900);
		assert.isAbove(times.open, 0);
	});

	test("a title alone is what holds", () => {
		const parts = of({
			bars: { open: { title: bar("title", { ms: 3000 }) } },
			bug: undefined,
		});
		assert.isUndefined(parts.title);
		assert.strictEqual(parts.hold.font, "title");
		assert.strictEqual(openTimes(parts).title, 0);
		// (Up as long as it says before the arena.)
		const { shut, hold } = openTimes(parts);
		assert.strictEqual(shut + hold!, 3000);
	});

	test("over the city with no picture of the teams: its matchup bar", () => {
		const bars = {
			matchup: bar("matchup"),
			matchupTitled: bar("titled"),
			open: { title: bar("title"), over: "city" as const, image: "arena" },
		};
		const parts = of({ bars, bug: undefined });
		assert.isTrue(parts.bar);
		assert.strictEqual(parts.hold.font, "matchup");
		assert.strictEqual(parts.image, "arena");
		assert.strictEqual(
			of({ bars, bug: undefined, titled: true }).hold.font,
			"titled",
		);
	});

	test("none of its own: made of its mark, colors and lettering", () => {
		const parts = of({
			bars: undefined,
			bug: {
				width: 100,
				height: 20,
				pieces: [],
				font: "Its Own",
				teamColors: { DUKE: ["#00539b"] },
			},
			logo: "mark",
		});
		assert.strictEqual(parts.title?.pieces[1]!.image, "mark");
		assert.strictEqual(parts.hold.font, "Its Own");
		assert.deepStrictEqual(parts.hold.teamColors, { DUKE: ["#00539b"] });
	});

	test("on no broadcast: ours", () => {
		assert.isUndefined(broadcastOpenOf({ bars: undefined, bug: undefined }));
	});
});
