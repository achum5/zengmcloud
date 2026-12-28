// A TOOL, not part of the game: the court's finishes at the rim from game
// film (public/img/moves/finishes.bin - see the game's moves/finish.ts), put
// into the game's language ahead (finishBake.ts). The filmed men themselves
// - 19 joints a frame, lifted off broadcast film, with the moments each
// turns on - are kept in tools/court3d-finishes/film.bin (joint numbers
// only, never film), so they can be put in again whenever our man's bones or
// how he is fitted change. Skipped unless asked for:
//
//   BAKE_FINISHES=1 npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/moves/finishes.tool.test.ts
//
// and with FILM_MOVES=/dir/of/moves, those there put in with the ones kept
// (one of the same name in place of it). (The dir: one <name>.json a move -
// frames[i].j the joints, y up, metres; info.events its takeoff/release/land
// frames - a dunk's too the frame his hands came off the rim - the hand it
// is laid in with and how many real frames a second it runs at, replays
// being slow; and an index.json saying which to use, what kind each is -
// "finish", "dunk" - and whose shot's camera could not be
// followed round, `turn: false`. DROP_FINISHES=a,b leaves those out.)
import { expect, test } from "vitest";
import { type Finish, packFinishes, unpackFinishes } from "./finish.ts";
import { FIT_OFF, finishOf } from "./finishBake.ts";
import {
	measured,
	mirrorOf,
	type Move,
	moveOf,
	pack,
	unpack,
} from "./library.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const env =
	(
		globalThis as {
			process?: { env: Record<string, string | undefined> };
		}
	).process?.env ?? {};
const FILM = "tools/court3d-finishes/film.bin";
// (Those fitted whole, how he leans and all: put in as they are, in place of
// one of the same name - see tools/court3d-finishes/README.md.)
const WHOLE = "tools/court3d-finishes/whole.json.gz";
const SERVED = "public/img/moves/finishes.bin";

// Kept of each, either side of its time in the air (seconds, real time):
// the gather into it, and the landing out of it.
const BEFORE = 0.45;
const AFTER = 0.3;
// (The way he went in to it: over this long before he left the floor -
// seconds, real time; as finishBake.ts reads it.)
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
type Read = (path: string, as?: string) => string;

const movesIn = (dir: string, read: Read): Move[] => {
	const index = JSON.parse(read(`${dir}/index.json`, "utf8")) as Record<
		string,
		{ use: string; kind?: string; turn?: false }
	>;
	return Object.entries(index).flatMap(([name, { use, kind, turn }]) => {
		if (use !== "whole") {
			return [];
		}
		const data = JSON.parse(read(`${dir}/${name}.json`, "utf8")) as {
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
		return [ev.hand === "l" ? mirrorOf(m) : m];
	});
};

test.skipIf(!env.BAKE_FINISHES)(
	"put the filmed finishes into the game's language",
	{ timeout: 300_000 },
	async () => {
		const { readFileSync, writeFileSync } = await importNode("node:fs");
		const { gunzipSync, gzipSync } = await importNode("node:zlib");
		const bytes: Uint8Array = gunzipSync(readFileSync(FILM));
		const kept = unpack(new Uint8Array(bytes).buffer);
		const more = env.FILM_MOVES ? movesIn(env.FILM_MOVES, readFileSync) : [];
		const whole = (
			JSON.parse(gunzipSync(readFileSync(WHOLE)).toString()) as (Omit<
				Finish,
				"rows"
			> & { rows: number[][] })[]
		).map((f): Finish => ({ ...f, rows: new Float32Array(f.rows.flat()) }));
		const out = new Set([
			...whole.map((f) => f.name),
			...more.map((m) => m.name),
			...(env.DROP_FINISHES ?? "").split(","),
		]);
		// (As they are kept: put in from the same numbers ever after.)
		const moves = unpack(
			pack([...kept.filter((m) => !out.has(m.name)), ...more]).slice().buffer,
		);
		// (Only those the game's man can follow closely.)
		const good = moves
			.map((m) => ({ m, ...finishOf(m) }))
			.filter(({ m, fit }) => {
				console.log(m.name, m.kind, "off by", fit.toFixed(3));
				return fit <= FIT_OFF;
			});
		expect(good.length).toBeGreaterThan(0);
		const fins = [...good.map(({ fin }) => fin), ...whole];
		const raw = packFinishes(fins);
		// (Read back as the game will, just so.)
		const back = unpackFinishes(raw, true);
		back.forEach((f, i) => {
			const { rows, ...what } = fins[i]!;
			expect({ ...f, rows: undefined }).toEqual({ ...what, rows: undefined });
			for (let d = 0; d < rows.length; d++) {
				expect(Math.abs(f.rows[d]! - rows[d]!)).toBeLessThan(0.251);
			}
		});
		writeFileSync(FILM, gzipSync(pack(good.map(({ m }) => m)), { level: 9 }));
		writeFileSync(SERVED, gzipSync(raw, { level: 9 }));
	},
);
