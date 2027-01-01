import { assert, test } from "vitest";
import { wayTo } from "./loadedWith.ts";

const COURT = "ui/views/LiveGame/court3d";
const DIRECTOR = `${COURT}/director.ts`;
// (What the first learned plays were staged by, and tests still are: 5.5 MB of a
// phone in each of the three that had it.)
const FIRST_LEARNED = `${COURT}/learned/engine.ts`;
const DRAWING_WITHOUT = [DIRECTOR, FIRST_LEARNED, `${COURT}/stepper.ts`, "zod"];
// (The court, and how its men move: the court's own thread has them. Loaded by
// a page that draws the court itself, as it comes to.)
const MOVING = [
	`${COURT}/court.ts`,
	`${COURT}/evaluate.ts`,
	`${COURT}/poses.ts`,
	`${COURT}/crew.ts`,
	`${COURT}/gpu/scene.ts`,
];

// What each script of the game must not have loaded with it. All of them are up
// through a 3D game, on a phone: what is in them unused is memory the game goes
// without (see loadedWith.ts).
type Without = [name: string, script: string, not: string[]];
const WITHOUT: Without[] = [
	[
		"the page",
		"ui/index.tsx",
		[
			...DRAWING_WITHOUT,
			...MOVING,
			`${COURT}/headMake.ts`,
			"common/cloudChanges.ts",
			"common/faceFromPhotoPrompt.ts",
			"ajv",
		],
	],
	[
		"a game's picture on the page",
		`${COURT}/Court3D.tsx`,
		[...DRAWING_WITHOUT, ...MOVING, `${COURT}/headMake.ts`],
	],
	// (On a page before any game of it is watched.)
	...["ahead.ts", "headsAhead.ts"].map((script): Without => [
		`a game made ready ahead (${script})`,
		`${COURT}/${script}`,
		[...DRAWING_WITHOUT, ...MOVING, `${COURT}/headSculpt.ts`],
	]),
	[
		"the court's own thread",
		`${COURT}/courtThread.ts`,
		[...DRAWING_WITHOUT, `${COURT}/headMake.ts`],
	],
	["a game's builder", "court/stage.ts", [FIRST_LEARNED, "zod"]],
	[
		"the league's worker",
		"worker/index.ts",
		["common/cloudChanges.ts", "worker/api/leagueFileValidators.ts", "ajv"],
	],
];

for (const [name, script, not] of WITHOUT) {
	test(`${name}: nothing loaded with it that it has no use for`, () => {
		for (const what of not) {
			assert.strictEqual(wayTo(script, what), undefined);
		}
	});
}

test("(and what is loaded with a script is seen to be)", () => {
	assert.isDefined(wayTo("court/stage.ts", DIRECTOR));
	assert.isDefined(wayTo("worker/index.ts", "zod"));
	assert.isDefined(wayTo("ui/index.tsx", "common/helpers.ts"));
});
