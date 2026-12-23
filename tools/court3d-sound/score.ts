// The sound of a staged game (see stage.test.ts) worked out as the court
// works it out, written down for listen.mjs to play.
//   score.mjs <tl.bin> <from s> <secs> <out.json> [speed] [playoffs]
// (SOUND_ERA=organ: in an old barn; SOUND_ARENA="Any Name": that building's own
// sound, see sound/arena.ts.)
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { deserialize } from "node:v8";
import {
	makeCamera,
	MAIN_RIG,
} from "../../src/ui/views/LiveGame/court3d/camera.ts";
import { MIX } from "../../src/ui/views/LiveGame/court3d/sound/mix.ts";
import { SoundScorer } from "../../src/ui/views/LiveGame/court3d/sound/score.ts";

const [file, from, secs, out, speed = "1", playoffs = ""] =
	process.argv.slice(2);
const tl = deserialize(readFileSync(file!));
const night = {
	playoffs: !!playoffs,
	full: 0.95,
	arena: process.env.SOUND_ARENA,
};
const cam = makeCamera({ x: 47, y: 25, width: 62 }, 1280, 720, MAIN_RIG);
const t0 = Number(from) * 1000;
const era = process.env.SOUND_ERA === "organ" ? "organ" : "system";
const scorer = new SoundScorer(night, era, true);
const film = scorer.film(
	tl,
	t0,
	t0 + Number(secs) * 1000 * Number(speed),
	cam,
	Number(speed),
	// (Whoever has been in the game: enough for its benches.)
	[...tl.tracks.values()].map(({ pid, team }) => ({ pid, team })),
);
// (Put in on top of the game's own, to hear one: SOUND_ADD=horn@10,fall@20.5)
for (const add of (process.env.SOUND_ADD ?? "").split(",").filter(Boolean)) {
	const [slot, at] = add.split("@") as [keyof typeof MIX, string];
	const speaker = slot === "horn" || slot === "hornShort";
	film.heard.push({
		slot,
		after: Number(at),
		gain: MIX[slot] ?? 0.5,
		near: 1,
		pan: 0,
		echo: speaker ? 0.5 : 0.16,
		key: Number(at) * 1000,
		bus: 0,
		fine: false,
		pace: 1,
		rate: 1,
		lasts: 0,
		hard: 1,
		tone: 0,
	});
}
writeFileSync(
	out!,
	JSON.stringify({
		night,
		era,
		secs: Number(secs),
		film,
		beats: tl.beats
			.filter(
				(b: any) =>
					b.actionStart >= t0 && b.actionStart < t0 + Number(secs) * 1000,
			)
			.map((b: any) => [+((b.actionStart - t0) / 1000).toFixed(1), b.type]),
	}),
);
const n: Record<string, number> = {};
for (const h of film.heard) {
	n[h.slot] = (n[h.slot] ?? 0) + 1;
}
console.log(JSON.stringify(n));
