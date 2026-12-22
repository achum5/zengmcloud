import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";

// THE HUB'S FRONT, LAID OUT: which of the night's stories leads, and what goes
// in the list of headlines. A day is told by its own games: the night before's
// are on the night before's page (Alex), and a game to come is told on its own
// card and nowhere else. The worker ranks everything on one scale (recapDay's
// stories, leagueNews); this only deals it out, the same way on every night -
// over, half played, not begun or days ahead - and nothing to two places on
// the page.

export type FrontItem = { key: string; weight: number } & (
	| { type: "story"; story: HubStory }
	| { type: "news"; news: HubNews }
);

export const NUM_HEADLINES = 9;

const byWeight = (a: FrontItem, b: FrontItem) => b.weight - a.weight;

export const arrangeFront = ({
	stories,
	previews,
	news,
	noGames = false,
}: {
	// The night's finals.
	stories: HubStory[];
	// Its games to come: what their cards say.
	previews: HubPreview[];
	news: HubNews[];
	// A day with none, played or to come: its news leads.
	noGames?: boolean;
}): {
	lead: FrontItem | undefined;
	// The game that leads: its card, then.
	leadGid: number | undefined;
	headlines: FrontItem[];
} => {
	const told = stories
		.map((story): FrontItem => ({
			type: "story",
			key: `story${story.gid}`,
			weight: story.weight,
			story,
		}))
		.sort(byWeight);
	// (A team's streak or place is told by its game's own headline.)
	const inGames = new Set(
		[...stories, ...previews.filter((x) => !x.plain)].flatMap((x) => [
			x.home.tid,
			x.away.tid,
		]),
	);
	const other = news
		.filter(
			(x) =>
				!(
					(x.kind === "streak" || x.kind === "standings") &&
					inGames.has(x.tids[0]!)
				),
		)
		.map((x): FrontItem => ({
			type: "news",
			key: x.key,
			weight: x.weight,
			news: x,
		}))
		.sort(byWeight);

	// (Before its first final a night opens with its games.)
	const lead = told[0] ?? (noGames ? other.shift() : undefined);

	// THE REST OF THE NIGHT'S GAMES HAVE THEIR HEADLINES ON THEIR CARDS: the
	// list is the league's news.
	return {
		lead,
		leadGid: lead?.type === "story" ? lead.story.gid : undefined,
		headlines: other.slice(0, NUM_HEADLINES),
	};
};
