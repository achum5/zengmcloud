// EVERY READ THE PAGE MAKES IS LISTED AS ONE. A call not in
// SKIP_CHANGESET_CAPTURE is taken for a league edit: turned away (answered
// undefined) while a shared league reconnects or catches up, and its drain
// takes another action's writes so far (see autoPlayPreviewRead.test.ts). A
// new read left off it works in every league but a shared one, so it was
// found there each time: team colors, the auto play preview, and courtGamesNext,
// asked as the league opens ("3D: heads made ahead TypeError", 2026-12-23).

import { assert, describe, test } from "vitest";

// Named like a read, and not one that can be listed.
const NOT_LISTED = new Set([
	// Ends a negotiation whose player is gone.
	"getNegotiationProps",
	// Asks the room itself whether this device may sim.
	"getAutoSimSafety",
	// Loads teams the way a sim does.
	"trivia82Simulate",
	// A write, to the cloud.
	"triviaPublishScores",
	// Rolled for a form at a tap, not read.
	"getRandomCollege",
	"getRandomCountry",
	"getRandomInjury",
	"getRandomJerseyNumber",
	"getRandomName",
	"getRandomRatings",
	"getRandomTeams",
	// Fills in the names this device makes players from.
	"getPlayerBioInfoDefaults",
	// Asked on the way to a phase change.
	"getUntilFreeAgencyWarning",
]);

const READ = /^(get[A-Z]|has[A-Z]|courtGames|trivia)|Listed$/;

describe("the page's reads in a shared league", () => {
	test("every one of them skips capture", async () => {
		const fs: any = await import(("node" + ":fs") as any);
		const read = (path: string): string =>
			fs.readFileSync(new URL(path, import.meta.url).pathname, "utf8");
		const index = read("../../index.ts");
		const from = index.indexOf("const SKIP_CHANGESET_CAPTURE");
		const listed = new Set(
			[
				...index
					.slice(from, index.indexOf("]);", from))
					.replaceAll(/\/\/.*$/gm, "")
					.matchAll(/"(\w+)"/g),
			].map((match) => match[1]!),
		);
		const api = read("../../api/index.ts");
		const main = api.slice(api.lastIndexOf("\tmain: {"));
		const names = [...main.matchAll(/^\t\t(\w+)[,:]/gm)].map(
			(match) => match[1]!,
		);
		const reads = names.filter((name) => READ.test(name));
		// (The api found, and read as meant.)
		assert.include(reads, "getPlayerFaces");
		assert.include(reads, "courtGamesNext");

		assert.deepEqual(
			reads.filter((name) => !listed.has(name) && !NOT_LISTED.has(name)),
			[],
		);
	});
});
