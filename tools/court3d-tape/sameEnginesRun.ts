// The same game staged by more than one JavaScript engine (see
// sameEngines.ts): bundled once, run by each engine at the same time, and
// how far apart they came out. For sameEngines.test.ts (a whole game, a
// tool) and court3d/sameGame.test.ts (a period, with the other checks).
import { execFile } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { rolldown } from "rolldown";
import { getRolldownTarget } from "../lib/browserslist.ts";
import { WHOLE_ON } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { jsonUrlsDefine } from "../lib/jsonUrls.ts";
import { sportFunctions } from "../lib/rolldownPlugins/sportFunctions.ts";

export type EngineRun = {
	engine: string;
	ms: number;
	prints: Record<string, string>[];
	pids: number[];
	samples: number;
	every: number;
	seen: Float64Array;
};

// Safari's engine (JavaScriptCore), as bun, where this computer has it.
export const bunPath = (): string | undefined => {
	for (const dir of (process.env.PATH ?? "").split(":")) {
		if (dir && existsSync(`${dir}/bun`)) {
			return `${dir}/bun`;
		}
	}
	const home = `${homedir()}/.bun/bin/bun`;
	return existsSync(home) ? home : undefined;
};

export const bundleSameEngines = async (out: string) => {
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
		// (As the game ships - see tools/lib/rolldownConfig.ts: it is there
		// that a Math.pow becomes each engine's own **.)
		minify: true,
	});
	await bundle.close();
	return script;
};

export const stageInEngines = (
	engines: string[],
	script: string,
	gamePath: string,
	opts: { out: string; possession?: boolean; parts?: number; every?: number },
): Promise<EngineRun[]> =>
	Promise.all(
		engines.map(
			(engine, k) =>
				new Promise<EngineRun>((resolve, reject) => {
					const prefix = `${opts.out}/${k}-${engine.replace(/\W/g, "")}`;
					execFile(
						engine,
						[
							script,
							gamePath,
							`public/img/possessions/${WHOLE_ON ? "whole" : "engine"}.bin`,
							prefix,
							opts.possession ? "possession" : "plays",
							String(opts.parts ?? 0),
							String(opts.every ?? 100),
						],
						{ maxBuffer: 1 << 26 },
						(error, _stdout, stderr) => {
							if (error) {
								reject(new Error(`${engine}: ${stderr || error.message}`));
								return;
							}
							const b = readFileSync(`${prefix}.bin`);
							resolve({
								...JSON.parse(readFileSync(`${prefix}.json`, "utf8")),
								seen: new Float64Array(
									b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength),
								),
							});
						},
					);
				}),
		),
	);

// Staged: which pieces are not the same to the bit. The picture (each
// engine's own sines and cosines, drawing): the furthest anybody is from
// himself, in feet.
export const enginesApart = (a: EngineRun, b: EngineRun) => {
	const parted: string[] = [];
	a.prints.forEach((print, k) => {
		for (const [what, p] of Object.entries(print)) {
			if (b.prints[k]?.[what] !== p) {
				parted.push(`part ${k}: ${what}`);
			}
		}
	});
	let worst = 0;
	let worstAt = "";
	const n = a.samples;
	for (let i = 0; i < a.seen.length; i += 3) {
		if (Number.isNaN(a.seen[i]!) && Number.isNaN(b.seen[i]!)) {
			continue;
		}
		const d = Math.hypot(
			a.seen[i]! - b.seen[i]!,
			a.seen[i + 1]! - b.seen[i + 1]!,
		);
		if (!(d <= worst)) {
			worst = d;
			const j = Math.floor(i / 3 / n);
			worstAt = `${a.pids[j] ?? "the ball"} at ${((((i / 3) % n) * a.every) / 1000).toFixed(1)} s`;
		}
	}
	return { parted, worst, worstAt };
};
