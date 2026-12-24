// node build/trial/file.mjs COPY OUT NAME: a full copy of a room as a league
// file, the game's own export (gzipped, which the game opens too).

import "../shims.ts";
import "../../src/worker/index.ts";
import { readFile, writeFile } from "node:fs/promises";
import { gzipSync } from "node:zlib";
import { local } from "../../src/ui/util/local.ts";
import makeExportStream from "../../src/ui/util/makeExportStream.ts";
import { idb } from "../../src/worker/db/index.ts";
import { openCopy, takeOverHooks } from "../league.ts";

const [copy, out, name] = process.argv.slice(2);
takeOverHooks();
await openCopy(await readFile(copy!));
await idb.cache.flush();
local.setState({ lid: 1 });
const stream = await makeExportStream([...idb.league.objectStoreNames], {
	compressed: true,
	name,
});
let json = "";
for await (const text of stream as any) {
	json += text;
}
JSON.parse(json);
const packed = gzipSync(json);
await writeFile(out!, packed);
console.log(`A league file, ${Math.round(packed.length / 1000)} kB`);
process.exit(0);
