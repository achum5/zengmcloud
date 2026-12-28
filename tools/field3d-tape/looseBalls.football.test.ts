// A TOOL, not a check: every loose ball of some games as the 3D field plays
// them, for looseBalls.py to set beside the NFL's own - where all 22 men and
// the ball are, ten times a second, from a second before it comes out to
// three after somebody has it. Skipped unless asked:
//
//   LOOSE_OUT=/tmp/loose.json LOOSE_SEEDS=301,302,303 npx vitest run \
//     --project football tools/field3d-tape/looseBalls.football.test.ts
//
// (Games with 25 times the fumbles a league has - seven in one, at that. As
// the new 3D has them; LOOSE_PLAIN=1: as the live field of today does.)
import { writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { compileField } from "../../src/ui/views/LiveGame/field3d/director.ts";
import { momentAt } from "../../src/ui/views/LiveGame/field3d/evaluate.ts";
import { simGames } from "../../src/ui/views/LiveGame/field3d/testGames.ts";

const STEP = 100;

test.skipIf(!process.env.LOOSE_OUT)(
	"loose balls for the football 3D game tape",
	async () => {
		const out: unknown[] = [];
		for (const seed of (process.env.LOOSE_SEEDS ?? "301").split(",")) {
			const [game] = await simGames([Number(seed)], { fumbleFactor: 25 });
			const { events, roster } = game!;
			const tl = compileField({
				events,
				players: roster,
				gid: Number(seed),
				...(process.env.LOOSE_PLAIN ? {} : { nfl: true as const }),
			});
			for (const [i, p] of tl.plays.entries()) {
				const lines = events.slice(p.i, tl.plays[i + 1]?.i ?? events.length);
				if (
					(p.kind !== "run" && p.kind !== "pass") ||
					!lines.some((e) => e.type === "fumble")
				) {
					continue;
				}
				const recovered = new Set(
					lines
						.filter((e) => e.type === "stat" && e.s === "defFmbRec")
						.map((e) => e.pid),
				);
				for (const [k, b] of p.ball.entries()) {
					const was = p.ball[k - 1];
					if (b.kind !== "fly" || b.spiral || b.down || was?.kind !== "held") {
						continue;
					}
					const has = p.ball.slice(k).find((s) => s.kind === "held");
					if (has?.kind !== "held" || !recovered.has(has.pid)) {
						continue;
					}
					const ids = p.parts.map((q) => q.pid);
					const men: number[][][] = [];
					const ball: number[][] = [];
					for (let t = b.t0 - 1000; t < has.t0 + 3000; t += STEP) {
						const m = momentAt(tl, t);
						const at = new Map(m.players.map((q) => [q.id, [q.x, q.y]]));
						men.push(ids.map((id) => at.get(id) ?? [Number.NaN, Number.NaN]));
						ball.push([m.focus?.x ?? Number.NaN, m.focus?.y ?? Number.NaN]);
					}
					out.push({
						name: `${seed} play ${i}`,
						out: 1000 / STEP,
						had: Math.round((has.t0 - b.t0 + 1000) / STEP),
						men,
						ball,
					});
				}
			}
		}
		writeFileSync(process.env.LOOSE_OUT!, JSON.stringify(out));
	},
	600_000,
);
