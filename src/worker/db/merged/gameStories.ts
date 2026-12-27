import type { GameStoryRow } from "../../../common/types.ts";
import { idb } from "../index.ts";
import { MergedStore, type Query } from "./engine.ts";

// A night's stories (a schedule day's, pro and college alike).
type GameStoriesSelector = { season: number; day: number };

class GameStoriesStore extends MergedStore<"gameStories", GameStoriesSelector> {
	protected override toQuery(
		selector: GameStoriesSelector | undefined,
	): Query<GameStoryRow> | undefined {
		if (selector === undefined) {
			return undefined;
		}
		const { season, day } = selector;
		return {
			fromDb: () =>
				idb.league.getAllFromIndex(
					"gameStories",
					"season, day",
					IDBKeyRange.only([season, day]),
				),
			matches: (row) => row.season === season && row.day === day,
		};
	}
}

export default new GameStoriesStore("gameStories");
