// node build/trial/league.mjs OUT [DAYS]: a made-up league, that many days in,
// as a full copy of a room (../league.ts). Every team is somebody's.

import "../shims.ts";
import "../../src/worker/index.ts";
import { writeFile } from "node:fs/promises";
import { PHASE } from "../../src/common/constants.ts";
import { makeSeededRandom } from "../../src/common/random.ts";
import { createArenaLeague } from "../../src/test/arena/runLeague.ts";
import { game, league, phase } from "../../src/worker/core/index.ts";
import { connectMeta, idb } from "../../src/worker/db/index.ts";
import { packCopy, takeOverHooks } from "../league.ts";

const [out, days = "0"] = process.argv.slice(2);
takeOverHooks();
Math.random = makeSeededRandom(29);
(idb as any).league = undefined;
(idb as any).meta = await connectMeta();
await createArenaLeague(1);
await league.setGameAttributes({ nbaCalendar: true, simStopDays: "" } as any);
await phase.newPhase(PHASE.REGULAR_SEASON, {});
for (let day = 0; day < Number(days); day++) {
	await game.play(1, {});
}
await league.setGameAttributes({
	userTids: Array.from({ length: 30 }, (_, tid) => tid),
	spectator: false,
	smartCpu: false,
} as any);
for (const t of await idb.cache.teams.getAll()) {
	t.simAtTip = true;
	await idb.cache.teams.put(t);
}
const packed = await packCopy(0);
await writeFile(out!, packed);
console.log(`A league ${days} days in, ${Math.round(packed.length / 1000)} kB`);
process.exit(0);
