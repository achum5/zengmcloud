import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";

// THE HUB'S HEADLINES: the league's news (leagueNews.ts), biggest first. Its
// games, played or to come, are told on their own cards, all the same size
// (Alex), and nothing is told in two places on the page: a team's streak or
// place is in its game's own headline.

export const NUM_HEADLINES = 9;

export const headlinesOf = ({
	stories,
	previews,
	news,
}: {
	// The night's finals.
	stories: Pick<HubStory, "home" | "away">[];
	// Its games to come: what their cards say.
	previews: Pick<HubPreview, "home" | "away" | "plain">[];
	news: HubNews[];
}): HubNews[] => {
	const inGames = new Set(
		[...stories, ...previews.filter((x) => !x.plain)].flatMap((x) => [
			x.home.tid,
			x.away.tid,
		]),
	);
	return news
		.filter(
			(x) =>
				!(
					(x.kind === "streak" || x.kind === "standings") &&
					inGames.has(x.tids[0]!)
				),
		)
		.sort((a, b) => b.weight - a.weight)
		.slice(0, NUM_HEADLINES);
};
