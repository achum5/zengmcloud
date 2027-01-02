// Where every man is over parts of a game, and nothing else of it: staged as every
// device stages it, nobody drawn.
//   node paths.mjs GAME.json OUT.jsonl K,K,... : a line a part - ten times a second
// the clock and the middle of each man's weight.
import { appendFileSync, readFileSync } from "node:fs";
import process from "node:process";
import { COLLEGE_GID_MIN } from "../../src/common/collegeGid.ts";
import { pickShotSpots, withShotsAt } from "../../src/common/shotSpots.ts";
import {
	buildClocks,
	gameClockAt,
} from "../../src/ui/views/LiveGame/court3d/clock.ts";
import { compileStaged } from "../../src/ui/views/LiveGame/court3d/director.ts";
import { weightSpotOf } from "../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { withEndsAt } from "../../src/ui/views/LiveGame/court3d/geometry.ts";
import { netsForTests } from "../../src/ui/views/LiveGame/court3d/learned/forTests.ts";
import { setNets } from "../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { partsOf } from "../../src/ui/views/LiveGame/court3d/parts.ts";
import { showWhole } from "../../src/ui/views/LiveGame/court3d/pictureSpeed.ts";

const [game, out, which] = process.argv.slice(2);
const name = game!
	.split("/")
	.at(-1)!
	.replace(/\.json$/, "");
const seed = Number(/(\d+)$/.exec(name)?.[1] ?? 1);
const college = seed >= 9000;
const gid = seed + (college ? COLLEGE_GID_MIN : 0);
const raw = JSON.parse(readFileSync(game!, "utf8"));
const keys = Object.keys(raw.players[0].ratings);
pickShotSpots(raw.events, gid, {
	ratings: {
		keys,
		of: Object.fromEntries(
			raw.players.map((p: any) => [p.pid, keys.map((k) => p.ratings[k])]),
		),
	} as any,
	era: 1,
});
const events = withShotsAt(raw.events) as any[];
const parts = partsOf(events);
setNets(await netsForTests());
showWhole(true);
for (const k of which ? which.split(",").map(Number) : parts.keys()) {
	if (k >= parts.length) {
		continue;
	}
	const tl: any = compileStaged({
		events,
		players: raw.players,
		gid,
		step: true,
		possession: true,
		floor: false,
		learned: true,
		part: parts[k],
		last: k === parts.length - 1,
		handOn: true,
	} as any);
	const clocks = buildClocks(tl, events, college);
	const from = tl.from ?? tl.beats[0]?.preStart ?? 0;
	const men = [...tl.tracks.values()].filter((t: any) => t.pid >= 0) as any[];
	const rows: unknown[] = [];
	withEndsAt(tl, from, () => {
		for (let t = from; t < tl.end; t += 100) {
			rows.push([
				Math.round((gameClockAt(clocks, t) ?? -1) * 1000) / 1000,
				...men.flatMap((tr) => {
					const p = weightSpotOf(tr, t);
					return p
						? [Math.round(p.x * 1000) / 1000, Math.round(p.y * 1000) / 1000]
						: [null, null];
				}),
			]);
		}
	});
	appendFileSync(
		out!,
		`${JSON.stringify({ game: seed, part: k, from, pids: men.map((m) => m.pid), rows, moves: men.map((m) => m.moves.length) })}\n`,
	);
}
