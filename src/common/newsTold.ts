// WHAT A GAME'S OWN HEADLINE HAS TOLD ALREADY: the things the league's news
// tells of a team or a man (worker/util/newsTrends.ts), and how a headline
// about a game says each, so that no page has one twice.
const TOLD = {
	streak: /straight|streak|in a row|skid|\b\d+-0\b|\b0-\d+\b/,
	first: /first (place|in)|top of|atop|into first/,
	unbeaten: /unbeaten|undefeated|perfect|winless|without a win|first win/,
	start: /start/,
	wins: /\bwins\b/,
	debut: /debut/,
	run: /straight|streak|in a row/,
	mark: /career/,
	scoring: /averag|scoring lead|leading scorer/,
	// (A game's own headline always says what it settled.)
	series: /./,
} as const;
export type NewsTopic = keyof typeof TOLD;
export const tells = (text: string, { topic }: { topic?: NewsTopic }) =>
	topic !== undefined && TOLD[topic].test(text);
