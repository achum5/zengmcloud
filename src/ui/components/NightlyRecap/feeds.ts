import {
	pickRecapPlays,
	playsPerGame,
	type RecapLength,
} from "../../../common/recapLength.ts";
import {
	subReel,
	type RecapPlay,
	type RecapReel,
} from "../../../common/recapReel.ts";
import { isLine } from "../../util/filterPlayerHighlights.ts";
import { toWorker } from "../../util/toWorker.ts";

// A NIGHT'S GAMES' PLAYS, as the Nightly Recap (index.tsx) and its story
// (RecapStory.tsx) fetch and cut them.

export type Feed = {
	events: any[];
	initialBoxScore: any;
	plays: RecapPlay[];
	// The whole game, slim (see common/recapGame.ts) - a game saved before
	// kept only its reel.
	game?: any[];
};

// The plays picked for a game at a length, or so many of them (see
// pickRecapPlays).
export const pickedOf = (
	feed: Feed,
	length: RecapLength | number,
	mvp: number | undefined,
) =>
	pickRecapPlays(
		feed.plays,
		typeof length === "number" ? length : playsPerGame(length),
		mvp,
	);

// The plays picked, cut out of the game's reel: each from the lines of its
// own possession that lead into it (see common/recapReel.ts).
export const clipOf = (feed: Feed, picked: readonly RecapPlay[]): RecapReel => {
	const ids = new Set(picked.map((p) => p.i));
	return subReel({ events: feed.events, plays: feed.plays }, (p) =>
		ids.has(p.i),
	);
};

// The night's games' plays, each fetched once, and fetched ahead.
// (`whole`: the whole game along with its reel.)
export type Feeds = Map<number, Promise<Feed | null>>;
export const loadFeed = (feeds: Feeds, gid: number, whole = false) => {
	let had = feeds.get(gid);
	if (!had) {
		had = (async () => {
			try {
				const got: any = await toWorker("main", "getRecapFeed", {
					gid,
					whole,
				});
				return got && got.plays?.length > 0 ? (got as Feed) : null;
			} catch (error) {
				console.error(error);
				return null;
			}
		})();
		feeds.set(gid, had);
	}
	return had;
};

// From just before a reel's first play - the game up to there applied at
// once, not staged a period at a time - to its last play's last line, no
// period's end or the game's staged after it.
export const spanOf = (
	clip:
		| { events: any[]; plays: { from: number; to: number }[] }
		| null
		| undefined,
): [number, number] => {
	if (!clip || clip.plays.length === 0) {
		return [0, 0];
	}
	let from = clip.plays[0]!.from - 1;
	while (from >= 0 && !isLine(clip.events[from])) {
		from -= 1;
	}
	return [from + 1, Math.max(...clip.plays.map((p) => p.to))];
};
