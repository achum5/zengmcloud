// A TOOL, not a check: whole games played by today's sim, random players, one
// file a seed, for the 3D bug finder (see README.md here). Skipped unless asked:
//
//   BUGS_SEEDS=1201,1202 BUGS_GAMES=/out \
//     npx vitest run --project basketball tools/court3d-bugs/simGames.test.ts
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { simRealGame } from "../../src/worker/core/GameSim.basketball/realGameForTests.ts";

const { BUGS_SEEDS, BUGS_GAMES } = process.env;

test.skipIf(!BUGS_SEEDS || !BUGS_GAMES)(
	"games for the 3D bug finder",
	async () => {
		mkdirSync(BUGS_GAMES!, { recursive: true });
		for (const seed of BUGS_SEEDS!.split(",")) {
			const file = `${BUGS_GAMES}/real_${seed}.json`;
			if (!existsSync(file)) {
				writeFileSync(file, JSON.stringify(await simRealGame(Number(seed))));
			}
		}
	},
	600_000,
);
