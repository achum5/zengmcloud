// The "trades" part of a player's mood: how many players his team has traded
// away lately. Each player a team trades away adds his worth (see
// tradedAwayCharge in worker/core/trade/tradeMood.ts) to that season's
// teamSeason.numPlayersTradedAway, and the seasons are blended with these
// weights - this season, last season, the season before.
export const TRADE_MOOD_WEIGHTS = [0.75, 0.5, 0.25] as const;

// Players start to mind once the blended total passes this.
export const TRADE_MOOD_THRESHOLD = 5;

// The mood component before difficulty and traits (moodComponents.ts): -1 for
// every 4 past the threshold, never above 0.
export const tradeMoodRaw = (blended: number) =>
	Math.min(-(blended - TRADE_MOOD_THRESHOLD) / 4, 0);

// The mood model's own curve (player.moodInfo: probWilling =
// 1 / (1 + exp(-0.7 * mood))): log odds of being willing per point of mood.
export const MOOD_SLOPE = 0.7;

// A chance of being willing, moved by that much mood.
export const shiftWilling = (prob: number, moodShift: number) =>
	1 / (1 + Math.exp(-(Math.log(prob / (1 - prob)) + MOOD_SLOPE * moodShift)));

// One player traded away, as his team's season row keeps him.
export type TradedAwayEntry = {
	pid: number;
	name: string;
	// What he added to the season's numPlayersTradedAway.
	value: number;
	// The trade's event, once it is logged.
	eid?: number;
};

// A team's blended total now and with some of its players traded away, and
// the mood hit each gives every player on the team (no trait).
export type TradeMoodNumbers = {
	before: number;
	after: number;
	hitBefore: number;
	hitAfter: number;
};

// The same numbers as one season's players will feel them, if nobody else is
// traded away until then.
export type TradeMoodYear = TradeMoodNumbers & { season: number };

// A player traded away, as the breakdown shows him: his position and ovr
// when he was traded (now, for the trade on screen), where he went, and what
// he added - undefined for trades from before players were itemized.
export type TradeMoodPlayer = {
	pid: number;
	name: string;
	pos?: string;
	ovr?: number;
	toTid?: number;
	value?: number;
	// Traded before players were recorded one by one: his share of what they
	// added together, by his worth then.
	estimated?: boolean;
};

export type TradeMoodSeason = {
	season: number;
	total: number;
	players: TradeMoodPlayer[];
	// What the players without a value of their own added, all together.
	earlierValue: number;
};

// "factor" turns the raw component into what every player on the team feels
// (the difficulty's part, finishedComponent); "factorLoyal" is the same for a
// player with the Loyal trait, when mood traits are on.
export type TradeMoodInfo = TradeMoodNumbers & {
	tid: number;
	factor: number;
	factorLoyal: number | undefined;
	// Whether players can turn a team down at all in this league.
	canRefuse: boolean;
	threshold: number;
	// The players the "after" numbers trade away, with what each would add.
	adding: TradedAwayEntry[];
	// False when the team has no row for this season yet, so a trade adds
	// nothing (processTrade charges only an existing row).
	charged: boolean;
	// This season and every later one that still remembers a trade made now.
	years: TradeMoodYear[];
	// With breakdown: the trade on screen's players, and each season's.
	addingPlayers?: TradeMoodPlayer[];
	seasons?: TradeMoodSeason[];
};
