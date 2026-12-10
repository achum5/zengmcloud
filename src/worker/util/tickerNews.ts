import type { EventBBGM } from "../../common/types.ts";

// tradingCard is your own card generator reporting back, not league news, and
// newLeague is a one-line greeting that would otherwise get a whole block of the
// ticker to itself for as long as the league is young.
const IGNORE_TYPES = new Set([
	"retiredList",
	"newTeam",
	"tradingCard",
	"newLeague",
]);
const MIN_NEWS_SCORE = 10;

// News big enough for the ticker (updateTickerItems.ts), and for the header's
// catching-up indicator to flash as it goes by (sync/v2/catchUpBeats.ts).
export const isTickerNews = (event: EventBBGM) =>
	!IGNORE_TYPES.has(event.type) &&
	event.score !== undefined &&
	event.score >= MIN_NEWS_SCORE;
