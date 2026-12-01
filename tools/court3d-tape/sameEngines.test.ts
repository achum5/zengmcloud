// A TOOL, not a check: the same game staged by two JavaScript engines - V8
// (Chrome, Android, node) and JavaScriptCore (Safari, every iPhone browser,
// bun) - staged to the bit the same, part by part, and the picture of it
// (drawn in each engine's own sines and cosines) the same to within an inch
// (a real game, 2026-12-01: 98% of it to the bit, and nowhere more than
// half an inch apart). Run after a change to the 3D staging or the shared
// math (see court3d/sameMath.ts); skipped unless asked:
//
//   SAME_ENGINES=node,bun SAME_GAME=/tmp/games/real_11.json \
//     npx vitest run --project basketball tools/court3d-tape/sameEngines.test.ts
//
// (A game from realGames.test.ts. SAME_POSSESSION=1: with the possession sim
// on. SAME_OUT=<dir>: where each engine's prints and picture go.)
import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import process from "node:process";
import { rolldown } from "rolldown";
import { assert, test } from "vitest";
import { getRolldownTarget } from "../lib/browserslist.ts";
import { jsonUrlsDefine } from "../lib/jsonUrls.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

const ENGINES = process.env.SAME_ENGINES?.split(",") ?? [];

test.skipIf(ENGINES.length < 2 || !process.env.SAME_GAME)(
	"the same game in every engine",
	async () => {
		const out = process.env.SAME_OUT ?? `${tmpdir()}/same-engines`;
		mkdirSync(out, { recursive: true });
		const bundle = await rolldown({
			input: new URL("sameEngines.ts", import.meta.url).pathname,
			platform: "node",
			plugins: [sportFunctions("production", "basketball")],
			transform: {
				define: {
					__NODE_ENV: JSON.stringify("production"),
					__SPORT: JSON.stringify("basketball"),
					...jsonUrlsDefine(undefined),
				},
				target: getRolldownTarget(),
			},
			checks: { moduleLevelDirective: false, pluginTimings: false },
		});
		const script = `${out}/sameEngines.mjs`;
		await bundle.write({
			file: script,
			format: "es",
			inlineDynamicImports: true,
		});
		type Run = {
			engine: string;
			ms: number;
			prints: Record<string, string>[];
			pids: number[];
			samples: number;
			seen: Float64Array;
		};
		const runs: Run[] = ENGINES.map((engine, k) => {
			const prefix = `${out}/${k}-${engine.replace(/\W/g, "")}`;
			execFileSync(
				engine,
				[
					script,
					process.env.SAME_GAME!,
					"public/img/possessions/engine.bin",
					prefix,
					process.env.SAME_POSSESSION ? "possession" : "plays",
				],
				{ stdio: "inherit", maxBuffer: 1 << 26 },
			);
			const b = readFileSync(`${prefix}.bin`);
			return {
				...JSON.parse(readFileSync(`${prefix}.json`, "utf8")),
				seen: new Float64Array(
					b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength),
				),
			};
		});
		const [first, ...rest] = runs;
		for (const r of runs) {
			console.log(`${r.engine}: staged in ${(r.ms / 1000).toFixed(1)} s`);
		}
		for (const r of rest) {
			// Staged: to the bit.
			const parted: string[] = [];
			first!.prints.forEach((print, k) => {
				for (const [what, p] of Object.entries(print)) {
					if (r.prints[k]?.[what] !== p) {
						parted.push(`part ${k}: ${what}`);
					}
				}
			});
			// The picture (each engine's own sines and cosines, drawing): the
			// furthest anybody is from himself.
			let worst = 0;
			let worstAt = "";
			const n = first!.samples;
			for (let i = 0; i < first!.seen.length; i += 3) {
				const a = first!.seen;
				const b = r.seen;
				if (Number.isNaN(a[i]!) && Number.isNaN(b[i]!)) {
					continue;
				}
				const d = Math.hypot(a[i]! - b[i]!, a[i + 1]! - b[i + 1]!);
				if (!(d <= worst)) {
					worst = d;
					const j = Math.floor(i / 3 / n);
					worstAt = `${first!.pids[j] ?? "the ball"} at ${(((i / 3) % n) / 10).toFixed(1)} s`;
				}
			}
			console.log(
				`${first!.engine} vs ${r.engine}: ${parted.length} staged pieces apart; the picture at most ${worst.toExponential(2)} ft apart (${worstAt || "nowhere"})`,
			);
			assert.deepEqual(parted, [], `${first!.engine} vs ${r.engine}`);
			assert.isBelow(worst, 1 / 12, worstAt);
		}
	},
	1_800_000,
);
