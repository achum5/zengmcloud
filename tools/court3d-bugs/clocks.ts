// The clocks on screen over parts of a game, and nothing else of it: staged as
// every device stages it, nobody drawn (a tenth of what record.ts takes).
//   node clocks.mjs GAME.json OUT.jsonl K,K,... : a line a part - its lines (what
// the sim's clock read, when it is shown) and the clock ten times a second.
import { appendFileSync, readFileSync } from "node:fs";
import process from "node:process";
import { COLLEGE_GID_MIN } from "../../src/common/collegeGid.ts";
import { pickShotSpots, withShotsAt } from "../../src/common/shotSpots.ts";
import {
	buildClocks,
	gameClockAt,
} from "../../src/ui/views/LiveGame/court3d/clock.ts";
import { compileStaged } from "../../src/ui/views/LiveGame/court3d/director.ts";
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
	const clock: (number | null)[] = [];
	withEndsAt(tl, from, () => {
		for (let t = from; t < tl.end; t += 100) {
			clock.push(
				Math.round((gameClockAt(clocks, t) ?? Number.NaN) * 1000) / 1000,
			);
		}
	});
	appendFileSync(
		out!,
		`${JSON.stringify({
			game: seed,
			part: k,
			from,
			end: tl.end,
			clock,
			fast: tl.fast,
			cuts: tl.cuts,
			beats: tl.beats
				.filter((b: any) => b.actionStart >= from - 1)
				.map((b: any) => ({
					i: b.i,
					type: b.type,
					pre: b.preStart,
					at: b.actionStart,
					end: b.end,
					clock: events[b.i]?.clock,
					shotClock: events[b.i]?.shotClock,
					pid: events[b.i]?.pid,
				})),
		})}\n`,
	);
}
