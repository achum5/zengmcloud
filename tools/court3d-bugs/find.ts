// THE 3D BUG FINDER, the one command (see README.md here):
//
//   node tools/court3d-bugs/find.ts --out /tmp/bugs
//
// Games from today's sim, staged as every device stages them and recorded as
// drawn (record.ts), everything that goes wrong in them found, counted and set
// beside the NBA (bugs.py), and the worst of each drawn (draw.py).
import { execFileSync, spawn } from "node:child_process";
import {
	copyFileSync,
	existsSync,
	mkdirSync,
	readdirSync,
	readFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { bundle } from "./bundle.ts";

const { values: a } = parseArgs({
	options: {
		// Where everything goes. Run again with the same one, it goes on from
		// what is there (a changed build: a new one, or --fresh).
		out: { type: "string", default: "/tmp/bugs" },
		// How many games, from which seed on - and one part in so many of each.
		games: { type: "string", default: "4" },
		seed: { type: "string", default: "1201" },
		every: { type: "string", default: "3" },
		// Another run's --out, to be set beside this one: the same games, as the
		// sim played them then, staged by today's build.
		base: { type: "string" },
		// Only these parts (1201_30,1202_31), or those of --base with the most of
		// one fault in them (walks_with_ball:6): a quick look at a fix.
		parts: { type: "string" },
		jobs: { type: "string", default: String(os.availableParallelism()) },
		// Only these of them (see bugs.py), recording nothing anew.
		only: { type: "string" },
		// How many kinds from the top of the list are drawn (0: none).
		pics: { type: "string", default: "15" },
		fresh: { type: "boolean", default: false },
	},
});

const here = import.meta.dirname;
const root = path.join(here, "../..");
const out = path.resolve(a.out);
const dirs = Object.fromEntries(
	["bin", "games", "rec"].map((d) => [d, path.join(out, d)]),
) as Record<"bin" | "games" | "rec", string>;
for (const d of Object.values(dirs)) {
	mkdirSync(d, { recursive: true });
}
const began = Date.now();
const say = (s: string) => {
	console.log(
		`${((Date.now() - began) / 1000).toFixed(0).padStart(5)} s  ${s}`,
	);
};

const asked = (): string[] | undefined => {
	const [fault, most] = a.parts?.split(":") ?? [];
	if (!a.parts || most === undefined) {
		return a.parts?.split(",");
	}
	if (!a.base) {
		throw new Error("--parts FAULT:N needs --base");
	}
	const all = JSON.parse(
		readFileSync(path.join(a.base, "bugs.json"), "utf8"),
	) as { moments: { bug: string; part: string }[] };
	const count = new Map<string, number>();
	for (const m of all.moments) {
		if (m.bug === fault) {
			count.set(m.part, (count.get(m.part) ?? 0) + 1);
		}
	}
	return [...count]
		.sort((p, q) => q[1] - p[1])
		.slice(0, Number(most))
		.map(([part]) => part);
};
const only = asked();
const seeds = only
	? [...new Set(only.map((p) => Number(p.split("_")[0])))]
	: Array.from({ length: Number(a.games) }, (_, i) => Number(a.seed) + i);
if (a.base) {
	for (const s of seeds) {
		const was = path.join(a.base, `games/real_${s}.json`);
		const is = `${dirs.games}/real_${s}.json`;
		if (existsSync(was) && !existsSync(is)) {
			copyFileSync(was, is);
		}
	}
}
if (seeds.some((s) => !existsSync(`${dirs.games}/real_${s}.json`))) {
	say(`playing ${seeds.length} games`);
	execFileSync(
		"npx",
		[
			"vitest",
			"run",
			"--project",
			"basketball",
			"tools/court3d-bugs/simGames.test.ts",
		],
		{
			cwd: root,
			stdio: ["ignore", "ignore", "inherit"],
			env: {
				...process.env,
				BUGS_SEEDS: seeds.join(","),
				BUGS_GAMES: dirs.games,
			},
		},
	);
}

const record = `${dirs.bin}/record.mjs`;
await bundle(path.join(here, "record.ts"), record);
const every = Number(a.every);
const todo: [number, number][] = [];
const ask = (seed: number, k: number) => {
	if (a.fresh || !existsSync(`${dirs.rec}/${seed}_${k}.json`)) {
		todo.push([seed, k]);
	}
};
for (const p of only ?? []) {
	const [seed, k] = p.split("_").map(Number);
	ask(seed!, k!);
}
for (const [i, seed] of only ? [] : seeds.entries()) {
	const parts = Number(
		execFileSync("node", [record, `${dirs.games}/real_${seed}.json`, "count"], {
			cwd: root,
			encoding: "utf8",
		}),
	);
	// (Each game from a different one on, so all of a game is looked at.)
	for (let k = i % every; k < parts; k += every) {
		ask(seed, k);
	}
}
say(`${todo.length} parts to record`);
let done = 0;
const failed: string[] = [];
const next = async (): Promise<void> => {
	const job = todo.shift();
	if (!job) {
		return;
	}
	const [seed, k] = job;
	await new Promise<void>((resolve) => {
		const p = spawn(
			"node",
			[
				record,
				`${dirs.games}/real_${seed}.json`,
				String(k),
				`${dirs.rec}/${seed}_${k}`,
			],
			{ cwd: root },
		);
		let said = "";
		p.stderr.on("data", (d) => (said += d));
		p.on("close", (code) => {
			if (code !== 0) {
				failed.push(`${seed}_${k}: ${said.slice(-400)}`);
			}
			resolve();
		});
	});
	done += 1;
	if (done % 10 === 0 || todo.length === 0) {
		say(`${done} recorded`);
	}
	return next();
};
await Promise.all(Array.from({ length: Number(a.jobs) }, () => next()));
for (const f of failed) {
	console.log(`NOT RECORDED ${f}`);
}

say(
	`looking through ${readdirSync(dirs.rec).filter((f) => f.endsWith(".f32")).length} parts`,
);
execFileSync(
	"python3",
	[
		path.join(here, "bugs.py"),
		"--out",
		out,
		...(a.base ? ["--base", path.resolve(a.base)] : []),
		...(a.only ? ["--only", a.only] : []),
		"--jobs",
		a.jobs,
	],
	{ stdio: "inherit" },
);
if (Number(a.pics) > 0) {
	execFileSync(
		"python3",
		[path.join(here, "draw.py"), "--out", out, "--top", a.pics],
		{ stdio: "inherit" },
	);
}
say("done");
