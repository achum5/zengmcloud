// THE SAME GAME IN TWO ENGINES (see sameEngines.test.ts): bundled, and run
// by each JavaScript engine asked for -
//
//   <engine> sameEngines.mjs <game.json> <whole.bin> <out> [possession] [parts] [every]
//
// - it stages a game a part at a time as the court worker does (see
// src/court), each part then its strides (see starts.ts), puts the parts
// together as the page does (only the first [parts] of them, if given), and
// writes:
//   <out>.json - each part's print, field by field, and each man's;
//   <out>.bin  - every man's spot and facing and the ball's, every 100 ms
//                (or [every] ms) of the game as the picture has it (doubles,
//                pid by pid).
import { readFileSync, writeFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { pickShotSpots, withShotsAt } from "../../src/common/shotSpots.ts";
import {
	compileStaged,
	type StageInput,
} from "../../src/ui/views/LiveGame/court3d/director.ts";
import {
	evalBall,
	evalPlayer,
} from "../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { setFilm } from "../../src/ui/views/LiveGame/court3d/film/load.ts";
import {
	setNets,
	WHOLE_ON,
} from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import { openWhole } from "../../src/ui/views/LiveGame/court3d/learned/whole.ts";
import {
	mergeCourt,
	partsOf,
	type Staged,
} from "../../src/ui/views/LiveGame/court3d/parts.ts";
import { bodyOf } from "../../src/ui/views/LiveGame/court3d/poses.ts";
import { withSpots } from "../../src/ui/views/LiveGame/court3d/shotSpots.ts";
import { startsOf } from "../../src/ui/views/LiveGame/court3d/starts.ts";

// FNV-1a over every number's bits (and every string), in the staged game's
// own order, Maps and all.
const f64 = new Float64Array(1);
const u32 = new Uint32Array(f64.buffer);
export const printOf = (root: unknown): string => {
	let h = 0x811c9dc5;
	const mix = (x: number) => {
		h = Math.imul(h ^ x, 0x01000193);
	};
	const seen = new WeakSet<object>();
	const walk = (v: unknown): void => {
		if (typeof v === "number") {
			f64[0] = v;
			mix(u32[0]!);
			mix(u32[1]!);
		} else if (typeof v === "string") {
			mix(1);
			for (let i = 0; i < v.length; i++) {
				mix(v.charCodeAt(i));
			}
		} else if (typeof v === "boolean") {
			mix(v ? 2 : 3);
		} else if (v === null || v === undefined) {
			mix(v === null ? 4 : 5);
		} else if (typeof v === "object") {
			if (seen.has(v)) {
				mix(6);
				return;
			}
			seen.add(v);
			if (Array.isArray(v) || ArrayBuffer.isView(v)) {
				const a = v as unknown as ArrayLike<unknown>;
				mix(7);
				mix(a.length);
				for (let i = 0; i < a.length; i++) {
					walk(a[i]);
				}
			} else if (v instanceof Map) {
				mix(8);
				for (const [k, x] of v) {
					walk(k);
					walk(x);
				}
			} else if (v instanceof Set) {
				mix(9);
				for (const x of v) {
					walk(x);
				}
			} else {
				mix(10);
				for (const k of Object.keys(v)) {
					walk(k);
					walk((v as Record<string, unknown>)[k]);
				}
			}
		}
	};
	walk(root);
	return (h >>> 0).toString(16).padStart(8, "0");
};

const run = async () => {
	const argv: string[] = (globalThis as any).process.argv;
	const [gamePath, binPath, out, mode, upTo, every] = argv.slice(2);
	const game = JSON.parse(readFileSync(gamePath!, "utf8"));
	const b = readFileSync(binPath!);
	const file = b.buffer.slice(
		b.byteOffset,
		b.byteOffset + b.byteLength,
	) as ArrayBuffer;
	setNets(WHOLE_ON ? await openWhole(file) : parseNets(file));
	// (And the film its men go by, beside them.)
	setFilm(
		gunzipSync(
			readFileSync(
				binPath!.replace(/possessions\/\w+\.bin$/, "moves/motion.bin"),
			),
		),
	);
	const gid = 4242;
	const events = structuredClone(game.events);
	pickShotSpots(events, gid);
	// The game's switches as a device in the league has them by default.
	const input: StageInput = {
		events: withShotsAt(events),
		players: game.players,
		gid,
		gender: "male",
		step: true,
		possession: mode === "possession",
		floor: false,
		learned: true,
		moves: false,
	};
	const all = partsOf(input.events);
	const end = all.at(-1)!.to;
	const parts = Number(upTo) > 0 ? all.slice(0, Number(upTo)) : all;
	const prints: Record<string, string>[] = [];
	let tl: Staged | undefined;
	const t0 = performance.now();
	for (const part of parts) {
		const staged = withSpots(
			compileStaged({ ...input, part, last: part.to === end }),
		) as Staged;
		const print: Record<string, string> = {};
		for (const [k, v] of Object.entries(staged)) {
			print[k] = printOf(v);
		}
		for (const [pid, track] of staged.tracks) {
			print[`man ${pid}`] = printOf(track);
		}
		// (Then each man's strides through it, as the worker sends them next -
		// see starts.ts: on the part's runs from here on.)
		print.starts = printOf(startsOf(staged));
		prints.push(print);
		tl = tl ? mergeCourt(tl, staged) : staged;
	}
	const ms = performance.now() - t0;
	// The picture of it.
	const body = bodyOf();
	const pids: number[] = game.players.map((p: { pid: number }) => p.pid);
	const at: number[] = [];
	for (let t = 0; t < tl!.end; t += Number(every) || 100) {
		at.push(t);
	}
	const seen = new Float64Array((pids.length + 1) * at.length * 3).fill(
		Number.NaN,
	);
	at.forEach((t, i) => {
		pids.forEach((pid, j) => {
			if (tl!.tracks.has(pid)) {
				const p = evalPlayer(tl!, pid, t);
				seen.set([p.x, p.y, p.yaw], (j * at.length + i) * 3);
			}
		});
		const ball = evalBall(tl!, t, () => body);
		seen.set([ball.x, ball.y, ball.z], (pids.length * at.length + i) * 3);
	});
	writeFileSync(`${out}.bin`, new Uint8Array(seen.buffer));
	const g = globalThis as any;
	writeFileSync(
		`${out}.json`,
		JSON.stringify({
			engine: g.Bun ? `bun ${g.Bun.version}` : `node ${g.process.version}`,
			ms: Math.round(ms),
			prints,
			pids,
			samples: at.length,
			every: Number(every) || 100,
		}),
	);
};

if ((globalThis as any).process?.argv?.[1]?.endsWith("sameEngines.mjs")) {
	await run();
}
