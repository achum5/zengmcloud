// A TOOL, not part of the game: the court's library of real movement
// (public/img/moves/library.bin - see the game's moves/library.ts) packed
// from the CMU trials in sets.ts, each read out of the capture as joints by
// bvh.py (one JSON a trial, 30 frames a second; the CMU BVH copy on
// GitHub - see bvh.py). Skipped unless
// asked for:
//
//   MOCAP_JOINTS=/dir/of/trial/json npx vitest run --project basketball \
//     tools/court3d-mocap/pack.test.ts
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { gzipSync } from "node:zlib";
import { expect, test } from "vitest";
import {
	KINDS,
	measured,
	type Move,
	moveOf,
	pack,
	unpack,
} from "../../src/ui/views/LiveGame/court3d/moves/library.ts";
import { SETS } from "./sets.ts";

const dir = process.env.MOCAP_JOINTS;

test.skipIf(!dir)("pack the library", { timeout: 120_000 }, () => {
	const moves: Move[] = [];
	for (const kind of KINDS) {
		for (const name of SETS[kind]!) {
			const data = JSON.parse(readFileSync(`${dir}/${name}.json`, "utf8"));
			const frames = data.frames.map((f: { j: unknown }) => f.j);
			const { leg, floor } = measured(frames);
			moves.push(moveOf(name, kind, data.fps, frames, leg, floor));
		}
	}
	const raw = pack(moves);
	// (Read back as the game will, just so.)
	const back = unpack(raw.buffer as ArrayBuffer);
	expect(back.length).toBe(moves.length);
	for (let m = 0; m < moves.length; m++) {
		const a = moves[m]!.joints;
		const b = back[m]!.joints;
		for (let d = 0; d < a.length; d += 97) {
			expect(Math.abs(a[d]! - b[d]!)).toBeLessThan(1e-3);
		}
	}
	writeFileSync(
		new URL("../../public/img/moves/library.bin", import.meta.url),
		gzipSync(raw, { level: 9 }),
	);
});
