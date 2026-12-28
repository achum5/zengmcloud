// A TOOL, not a check: every tackle of some games as the new 3D field plays
// them, for tackles.py to set beside the NFL's own - where the man with the
// ball and all of the other side are, ten times a second, from two and a half
// seconds before he goes down to a second after. Skipped unless asked:
//
//   TACKLES_OUT=/tmp/tackles.json TACKLES_SEEDS=7,23 npx vitest run \
//     --project football tools/field3d-tape/tackles.football.test.ts
import { writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { compileField } from "../../src/ui/views/LiveGame/field3d/director.ts";
import { momentAt } from "../../src/ui/views/LiveGame/field3d/evaluate.ts";
import { simGames } from "../../src/ui/views/LiveGame/field3d/testGames.ts";

const BEFORE = 25;
const AFTER = 10;

test.skipIf(!process.env.TACKLES_OUT)(
	"tackles for the football 3D game tape",
	async () => {
		const out: unknown[] = [];
		for (const seed of (process.env.TACKLES_SEEDS ?? "7").split(",")) {
			const [game] = await simGames([Number(seed)]);
			const tl = compileField({
				events: game!.events,
				players: game!.roster,
				gid: Number(seed),
				nfl: true,
			});
			for (const play of tl.plays) {
				const fromScrimmage = play.kind === "run" || play.kind === "pass";
				if (fromScrimmage === (process.env.TACKLES_KICKS === "1")) {
					continue;
				}
				for (const him of play.parts) {
					const fall = him.legs.find(
						(l) =>
							(l.move === "tackled" || l.move === "tackledBack") &&
							Math.abs(l.t0 - play.whistle) < 1200,
					);
					const last = play.ball.findLast((b) => fall && b.t0 <= fall.t0);
					if (!fall || last?.kind !== "held" || last.pid !== him.pid) {
						continue;
					}
					const they = play.parts.filter((p) => p.team !== him.team);
					const frames = Array.from({ length: BEFORE + AFTER + 1 }, (_, k) => {
						const at = new Map(
							momentAt(tl, fall.t0 + (k - BEFORE) * 100).players.map((q) => [
								q.id,
								[q.x, q.y],
							]),
						);
						return {
							him: at.get(him.pid),
							they: they.map((p) => at.get(p.pid)),
						};
					});
					out.push({
						him: frames.map((f) => f.him),
						they: they.map((_, i) => frames.map((f) => f.they[i])),
					});
				}
			}
		}
		writeFileSync(process.env.TACKLES_OUT!, JSON.stringify(out));
	},
	600_000,
);
