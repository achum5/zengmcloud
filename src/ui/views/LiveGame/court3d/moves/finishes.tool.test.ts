// A TOOL, not part of the game: the court's finishes at the rim from game
// film (public/img/moves/finishes.bin - see the game's moves/finish.ts),
// packed from the film-to-motion pilot's moves: each a man's 19 joints a
// frame, lifted off broadcast film, with the moments it turns on (off the
// floor, the ball let go, down again). Only joint numbers go in the file -
// never film. Skipped unless asked for:
//
//   FILM_MOVES=/dir/of/moves npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/moves/finishes.tool.test.ts
//
// (The dir: one <name>.json a move - frames[i].j the joints, y up, metres;
// info.events its takeoff/release/land frames - a dunk's too the frame his
// hands came off the rim - the hand it is laid in with and how many real
// frames a second it runs at, replays being slow; and an index.json saying
// which are whole finishes, gather to landing, which of them dunks, and
// which shots' cameras could not be followed round - see `turn`.)
import { expect, test } from "vitest";
import {
	measured,
	mirrorOf,
	type Move,
	moveOf,
	pack,
	unpack,
} from "./library.ts";
import { finishesNow, setFinishes } from "./finish.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const dir = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.FILM_MOVES;

// Kept of each, either side of its time in the air (seconds, real time):
// the gather into it, and the landing out of it.
const BEFORE = 0.45;
const AFTER = 0.3;
// (The way he went in to it: over this long before he left the floor -
// seconds, real time; as finish.ts reads it.)
const TURN_WAY_S = 0.25;

type P3 = [number, number, number];
type Events = {
	takeoff: number;
	release: number;
	land: number;
	free?: number;
	hand: "l" | "r";
	fps_est: number;
};

test.skipIf(!dir)("pack the finishes", { timeout: 120_000 }, async () => {
	const { readFileSync, writeFileSync } = await importNode("node:fs");
	const { gzipSync } = await importNode("node:zlib");
	const index = JSON.parse(readFileSync(`${dir}/index.json`, "utf8")) as Record<
		string,
		{ use: string; kind?: string; turn?: false }
	>;
	const moves: Move[] = [];
	for (const [name, { use, kind, turn }] of Object.entries(index)) {
		if (use !== "whole") {
			continue;
		}
		const data = JSON.parse(readFileSync(`${dir}/${name}.json`, "utf8")) as {
			frames: { j: Record<string, P3> }[];
			info: { events: Events };
		};
		const ev = data.info.events;
		const all = data.frames.map((f) => f.j);
		const { leg, floor } = measured(all);
		const a = Math.max(0, Math.round(ev.takeoff - BEFORE * ev.fps_est));
		const b = Math.min(
			all.length - 1,
			Math.round(ev.land + AFTER * ev.fps_est),
		);
		const m = moveOf(
			name,
			kind ?? "finish",
			ev.fps_est,
			all.slice(a, b + 1),
			leg,
			floor,
		);
		m.marks = {
			off: ev.takeoff - a,
			release: ev.release - a,
			land: ev.land - a,
			...(ev.free !== undefined ? { free: ev.free - a } : {}),
		};
		// (A shot whose camera can't be followed round - cut to another
		// camera in it, or swung round him faster than its turn was read -
		// his hips facing the way he went in to it all through: how he holds
		// himself about them the film's, how he turns the game's.)
		if (turn === false) {
			const off = m.marks.off!;
			const b0 = Math.max(0, Math.round(off - TURN_WAY_S * m.fps));
			const wx = m.root[off * 4]! - m.root[b0 * 4]!;
			const wz = m.root[off * 4 + 1]! - m.root[b0 * 4 + 1]!;
			const n = Math.hypot(wx, wz) || 1;
			for (let i = 0; i < m.n; i++) {
				m.root[i * 4 + 2] = wx / n;
				m.root[i * 4 + 3] = wz / n;
			}
		}
		// (Every one laid in with his right: one with his left the other way
		// round - the game turns any of them round for a left hand.)
		moves.push(ev.hand === "l" ? mirrorOf(m) : m);
	}
	// (Only the ones the game will play: fitted as it fits them, those it
	// can't follow closely left out - see finish.ts's FIT_OFF.)
	setFinishes(moves);
	const kept = new Set(finishesNow().map((f) => f.move.name));
	setFinishes(undefined);
	const played = moves.filter((m) => kept.has(m.name));
	expect(played.length).toBeGreaterThan(0);
	const raw = pack(played);
	// (Read back as the game will, just so.)
	const back = unpack(raw.buffer as ArrayBuffer);
	expect(back.length).toBe(played.length);
	for (let m = 0; m < played.length; m++) {
		expect(back[m]!.marks).toEqual(played[m]!.marks);
		const a = played[m]!.joints;
		const b = back[m]!.joints;
		for (let d = 0; d < a.length; d += 37) {
			expect(Math.abs(a[d]! - b[d]!)).toBeLessThan(1e-3);
		}
	}
	writeFileSync(
		new URL("../../../../../../public/img/moves/finishes.bin", import.meta.url),
		gzipSync(raw, { level: 9 }),
	);
});
