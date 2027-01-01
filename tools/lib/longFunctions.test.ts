import { readdirSync } from "node:fs";
import { assert, test } from "vitest";
import { longFunctions } from "./longFunctions.ts";

const COURT = "src/ui/views/LiveGame/court3d";
const MOST = 3500;

// (Run once, for the tables they make - or not in a game at all.)
const ONCE = new Set(["poses.ts ANIMS"]);
const NOT_IN_A_GAME = new Set(["learned/engine.ts"]);

// Too long? Put the longest of its blocks each in a function of its own: see
// court3d/apart.ts.
test("no function of the 3D court is longer than a phone has room for", () => {
	const long = readdirSync(COURT, { recursive: true, encoding: "utf8" })
		.filter(
			(file) =>
				/(?<!\.test|\.d)\.tsx?$/.test(file) &&
				!NOT_IN_A_GAME.has(file.replaceAll("\\", "/")),
		)
		.flatMap((file) =>
			longFunctions(`${COURT}/${file}`, MOST).map(({ name, line, parts }) => ({
				of: `${file} ${name}`,
				line,
				parts,
			})),
		)
		.filter(({ of }) => !ONCE.has(of))
		.map(({ of, line, parts }) => `${of} (line ${line}): ${parts}`);
	assert.deepEqual(long, []);
});
