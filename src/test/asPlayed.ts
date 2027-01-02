// EVERY GAME A TEST STAGES, STAGED AS DEVICES STAGE THEM (this branch only).
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { netsForTests } from "../ui/views/LiveGame/court3d/learned/forTests.ts";
import { setNets } from "../ui/views/LiveGame/court3d/learned/load.ts";

(globalThis as any).AS_PLAYED = true;
setNets(await netsForTests());
if (process.env.AS_DRAWN) {
	const { setNet } = await import("../ui/views/LiveGame/court3d/mover/men.ts");
	const { readNet } =
		await import("../ui/views/LiveGame/court3d/mover/net.ts");
	const b = readFileSync("public/img/moves/mover.bin");
	setNet(readNet(new Uint8Array(b[0] === 0x1f ? gunzipSync(b) : b)));
}
