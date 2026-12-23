// A TOOL, not a check: a real game (see ../court3d-tape/realGames.test.ts)
// staged as the 3D court plays it, its first `SOUND_PARTS` pieces, and kept
// whole - for its sound to be worked out and listened to (see README.md).
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { serialize } from "node:v8";
import { test } from "vitest";
import { withShotsAt } from "../../src/common/shotSpots.ts";
import {
	compileCourtPart,
	type CourtInput,
} from "../../src/ui/views/LiveGame/court3d/director.ts";
import { setNets } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import {
	mergeCourt,
	partsOf,
	type Staged,
} from "../../src/ui/views/LiveGame/court3d/parts.ts";

test.skipIf(!process.env.SOUND_GAME)(
	"a game staged for its sound",
	() => {
		const bin = readFileSync("public/img/possessions/engine.bin");
		setNets(
			parseNets(
				bin.buffer.slice(
					bin.byteOffset,
					bin.byteOffset + bin.byteLength,
				) as ArrayBuffer,
			),
		);
		const raw = JSON.parse(readFileSync(process.env.SOUND_GAME!, "utf8"));
		const input: CourtInput = {
			events: withShotsAt(raw.events),
			players: raw.players,
			gid: 1,
			step: true,
			possession: true,
			learned: true,
			// (SOUND_TITLE=1: game seven of the finals.)
			...(process.env.SOUND_TITLE
				? { stakes: { won: [3, 3], toWin: 4, finals: true, onFloor: true } }
				: {}),
		};
		const parts = partsOf(input.events);
		// (-1 its last piece, -2 the one before it.)
		const want = (process.env.SOUND_PARTS ?? "0")
			.split(",")
			.map(Number)
			.map((k) => (k < 0 ? k + parts.length : k))
			.filter((k) => k >= 0 && k < parts.length);
		let tl: Staged | undefined;
		for (const k of want) {
			const piece = compileCourtPart(input, parts[k]!, k === parts.length - 1);
			tl = tl ? mergeCourt(tl, piece) : piece;
		}
		writeFileSync(process.env.SOUND_TL ?? "/tmp/tl.bin", serialize(tl));
		console.log(
			`pieces ${want.join(",")} of ${parts.length}; from ${(tl as any).from} to ${tl!.end}`,
		);
	},
	600_000,
);
