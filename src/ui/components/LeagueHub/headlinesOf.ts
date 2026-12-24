import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import { tells } from "../../../common/newsTold.ts";

// THE HUB'S HEADLINES: the league's news (topNews.ts), the biggest first. Its
// games, played or to come, are told on their own cards, all the same size
// (Alex), and nothing is told in two places on the page: what a team's or a
// man's card says of it is left to the card.

export const NUM_HEADLINES = 9;

export const headlinesOf = ({
	stories,
	previews,
	news,
}: {
	// The night's finals.
	stories: Pick<HubStory, "home" | "away" | "headline">[];
	// Its games to come: what their cards say.
	previews: Pick<HubPreview, "home" | "away" | "headline" | "also">[];
	// (In order already.)
	news: HubNews[];
}): HubNews[] => {
	const cards = [
		...stories.map((x) => ({ ...x, says: x.headline })),
		...previews.map((x) => ({
			...x,
			says: [x.headline, ...(x.also ?? [])].join(". "),
		})),
	];
	return news
		.filter(
			(x) =>
				!cards.some((card) => {
					const plays = (tid: number | undefined) =>
						tid === card.home.tid || tid === card.away.tid;
					return (
						plays(x.tids[0]) &&
						(x.topic !== "series" || plays(x.tids[1])) &&
						tells(card.says, x)
					);
				}),
		)
		.slice(0, NUM_HEADLINES);
};
