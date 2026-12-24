import { assert, test } from "vitest";
import { withWire } from "../../../worker/util/recapWire.ts";
import { byTeam, parseStory, shortStory } from "./storyParts.ts";

// A game's story as the recap writes it (its closing parts by recapWire's
// own assembly), in its parts.
const note = withWire(
	"Celtics rally from 18 down to beat Heat 125-110\n\nJayson Tatum exploded for 41 points.\n\nThe Heat led 69-55 at halftime.\n\nBam Adebayo had 20 and 10.",
	{
		dateline: "MIAMI",
		closing: [
			"### Takeaways",
			"Celtics: Boston leads the East by 3 games.",
			"Heat: Antetokounmpo has four double-doubles in a row.",
			"### Key stat",
			"Boston shot 52.2% from the field, Miami 45.1%.",
			"### Up next",
			"Celtics: Visit the Sacramento Kings on Thursday.",
			"Heat: Host the Oklahoma City Thunder on Thursday.",
		].join("\n\n"),
	},
);

test("headline, first paragraph, the rest and the closing parts", () => {
	const story = parseStory(note)!;
	assert.strictEqual(
		story.headline,
		"Celtics rally from 18 down to beat Heat 125-110",
	);
	assert.strictEqual(
		story.lede,
		"MIAMI — Jayson Tatum exploded for 41 points.",
	);
	assert.strictEqual(
		story.more,
		"The Heat led 69-55 at halftime.\n\nBam Adebayo had 20 and 10.",
	);
	assert.deepEqual(
		story.parts.map((p) => p.title),
		["Takeaways", "Key stat", "Up next"],
	);
	assert.deepEqual(
		byTeam(
			story.parts.find((p) => p.title === "Up next"),
			["Heat", "Celtics"],
		),
		[
			"Host the Oklahoma City Thunder on Thursday.",
			"Visit the Sacramento Kings on Thursday.",
		],
	);
});

test("a note written in by hand: the story, no parts", () => {
	const story = parseStory("# A big night\n\nWhat a game.")!;
	assert.strictEqual(story.headline, "A big night");
	assert.strictEqual(story.lede, "What a game.");
	assert.strictEqual(story.more, "");
	assert.deepEqual(story.parts, []);
	assert.deepEqual(byTeam(undefined, ["Heat"]), [undefined]);
	assert.isUndefined(parseStory("  "));
});

test("its short version: whole sentences from its closing parts", () => {
	assert.strictEqual(
		shortStory(note),
		"Boston leads the East by 3 games. Antetokounmpo has four double-doubles in a row.",
	);
	assert.strictEqual(
		shortStory("# A big night\n\nBOSTON — What a [game](/l/1/game). Yes."),
		"What a game. Yes.",
	);
	// (Room for less: its first sentence, whole.)
	assert.strictEqual(shortStory(note, 65), "Boston leads the East by 3 games.");
	assert.strictEqual(shortStory("A big night"), "");
	// (Under a headline that's said it already: from the next sentence on.)
	assert.strictEqual(
		shortStory(note, 65, "Boston leads the East after beating Miami"),
		"Antetokounmpo has four double-doubles in a row.",
	);
});
