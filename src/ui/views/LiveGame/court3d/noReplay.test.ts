import { assert, test } from "vitest";
import { replayed } from "./playback.ts";
import { playedGame, gidOf, playedCourt } from "./testGame.ts";

// A line marked `replay: false` (a reel's own choice - the Nightly Recap's
// story keeps its replays for the shot that won it) is never shown again:
// what it marked, kept from a replay; the lines left unmarked keep theirs.
test("lines marked replay: false are not shown again", () => {
	const { events, players } = playedGame("b", 120);
	const gid = gidOf("b");
	const all = playedCourt({ events, players, gid });
	const shown = all.fx.filter(replayed);
	assert.isAtLeast(shown.length, 4);

	// Every line from the middle of the game on marked.
	const half = Math.floor(events.length / 2);
	const marked = events.map((e, i) =>
		i >= half ? { ...e, replay: false } : e,
	);
	const tl = playedCourt({ events: marked, players, gid });
	const startOfMarked = tl.beats.find((b) => b.i >= half)?.preStart ?? Infinity;
	const after = tl.fx.filter(replayed);
	assert.isAtLeast(after.length, 1);
	for (const f of after) {
		assert.isBelow(f.t, startOfMarked, `replayed at ${f.t}`);
	}
	assert.isBelow(after.length, shown.length);
}, 120_000);
