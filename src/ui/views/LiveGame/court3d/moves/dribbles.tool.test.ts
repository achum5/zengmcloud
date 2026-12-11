// A TOOL, not part of the game: filmed dribbling (the film-to-motion work's
// dribbling men, lifted off broadcast film with the camera solved off the
// court's painted lines) fitted to the game's skeleton as the game fits film
// (fit.ts), each frame's pose written beside the move for measuring.
// Skipped unless asked for:
//
//   FILM_MOVES=/dir/of/moves npx vitest run --project basketball \
//     src/ui/views/LiveGame/court3d/moves/dribbles.tool.test.ts
//
// (The dir: one <name>.json a stretch - frames[i].j the joints, y up,
// metres; info its dribble.)
import { expect, test } from "vitest";
import { FIT, posesOf } from "./fit.ts";
import { measured, moveOf } from "./library.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const dir = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.FILM_MOVES;
const only = (
	globalThis as { process?: { env: Record<string, string | undefined> } }
).process?.env.FILM_ONLY;

type P3 = [number, number, number];

test.skipIf(!dir)(
	"fit the filmed dribbling",
	{ timeout: 600_000 },
	async () => {
		const { readFileSync, readdirSync, writeFileSync } =
			await importNode("node:fs");
		const names = (readdirSync(dir) as string[])
			.filter((f) => f.endsWith(".json") && !f.endsWith(".poses.json"))
			.map((f) => f.slice(0, -5))
			.filter((n) => !only || only.split(",").includes(n));
		let done = 0;
		for (const name of names) {
			const data = JSON.parse(readFileSync(`${dir}/${name}.json`, "utf8")) as {
				fps: number;
				frames: { j: Record<string, P3> }[];
				info?: { dribble?: unknown };
			};
			if (!data.info?.dribble) {
				continue;
			}
			const all = data.frames.map((f) => f.j);
			const { leg, floor } = measured(all);
			const m = moveOf(name, "dribble", data.fps, all, leg, floor);
			const g = posesOf(m, 1);
			let step = g.next();
			while (!step.done) {
				step = g.next();
			}
			const { at, poses, errs } = step.value;
			writeFileSync(
				`${dir}/${name}.poses.json`,
				JSON.stringify({
					keys: FIT,
					at,
					errs: errs.map((e) => Math.round(e * 1000) / 1000),
					poses: poses.map((q) => FIT.map((k) => Math.round(q[k] * 100) / 100)),
					root: Array.from(m.root, (v) => Math.round(v * 1000) / 1000),
				}),
			);
			done++;
		}
		expect(done).toBeGreaterThan(0);
	},
);
