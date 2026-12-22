import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";

// THE HUB'S FRONT, LAID OUT: which of the night's stories leads, which run
// under it with a picture, and what goes in the list of headlines. (A game to
// come is told on its own card and nowhere else: Alex.) The worker
// ranks everything on one scale (recapDay's stories, gamePreviews, leagueNews);
// this only deals it out, the same way on every night - over, half played,
// not begun or days ahead - and nothing to two places on the page.

export type FrontItem = { key: string; weight: number } & (
	| { type: "story"; story: HubStory; lastNight?: true }
	| { type: "news"; news: HubNews }
);

export const NUM_SECONDS = 3;
export const NUM_HEADLINES = 9;
// News big enough to run with a picture before last night's games.
const BIG_NEWS = 45;

const byWeight = (a: FrontItem, b: FrontItem) => b.weight - a.weight;

export const arrangeFront = ({
	stories,
	previews,
	news,
	last = [],
	live = false,
}: {
	// Tonight's finals.
	stories: HubStory[];
	// Its games to come: what their cards say.
	previews: HubPreview[];
	news: HubNews[];
	// Before its first final: the night before's.
	last?: HubStory[];
	// A game being played live is over it all.
	live?: boolean;
}): {
	lead: FrontItem | undefined;
	// The one of the night's own games that leads: its card, then.
	leadGid: number | undefined;
	seconds: FrontItem[];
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
	const before = last
		.map((story): FrontItem => ({
			type: "story",
			key: `last${story.gid}`,
			weight: story.weight,
			story,
			lastNight: true,
		}))
		.sort(byWeight);
	// (A team's streak or place is told by its game's own headline.)
	const inGames = new Set(
		[...stories, ...last, ...previews.filter((x) => !x.plain)].flatMap((x) => [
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

	// News big enough to lead, or to run with a picture.
	const bigNews = () => {
		const i = other.findIndex(
			(x) => x.type === "news" && x.news.man && x.weight >= BIG_NEWS,
		);
		return i < 0 ? undefined : other.splice(i, 1)[0];
	};

	// Tonight's best, or last night's till there is one. (With games to come and
	// nothing else to tell, they lead themselves.)
	const lead =
		told[0] ??
		(live
			? undefined
			: (before.shift() ??
				bigNews() ??
				(previews.length === 0 ? other.shift() : undefined)));
	const leadGid =
		lead?.type === "story" && !lead.lastNight ? lead.story.gid : undefined;

	// THE REST OF THE NIGHT'S GAMES HAVE THEIR HEADLINES ON THEIR CARDS. Under
	// the lead run last night's, till tonight has a final, behind any news as
	// big; the league's news is in the list.
	const seconds: FrontItem[] = [];
	if (before.length > 0) {
		while (seconds.length < NUM_SECONDS) {
			const item = bigNews();
			if (!item) {
				break;
			}
			seconds.push(item);
		}
		seconds.push(...before.splice(0, NUM_SECONDS - seconds.length));
	}

	return {
		lead,
		leadGid,
		seconds,
		headlines: [...before, ...other].sort(byWeight).slice(0, NUM_HEADLINES),
	};
};
