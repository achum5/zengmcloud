import type { CardTierShown } from "./cardTemplate.ts";

// WHICH VERSION OF HIS CARD A PLAYER'S SEASON GETS. The real hobby ranks
// cards by how few exist: the plain base card is common, a shiny unnumbered
// version sits above it, then color versions stamped with a serial number (a
// lower number is rarer), and a one-of-one at the top. Here the rarer the
// card, the better the season: every season in the league is ranked by the
// value the player added (win shares), and the rank picks the version.

export type CardTierId =
	| "black"
	| "gold"
	| "orange"
	| "green"
	| "blue"
	| "silver"
	| "base";

export type CardTier = {
	id: CardTierId;
	label: string;
	// How many were "made" - numbered versions only.
	of?: number;
	// Its color, for frames that take it (see `tier(...)` in cardTemplate.ts).
	color?: string;
	// The color its serial number is stamped in, when not `color`: silver foil
	// on the black 1/1, a lighter green and blue (numbers are stamped on dark
	// plates, where the versions' own colors would not read).
	foil?: string;
	// The share of a season's players who get this version or better, after
	// the ones above it (the 1/1 always goes to exactly one).
	share: number;
};

// Best first.
export const CARD_TIERS: CardTier[] = [
	{
		id: "black",
		label: "Black",
		of: 1,
		color: "#121212",
		foil: "#d4d9dd",
		share: 0,
	},
	{ id: "gold", label: "Gold", of: 10, color: "#d1a23a", share: 0.01 },
	{ id: "orange", label: "Orange", of: 25, color: "#ef7d22", share: 0.02 },
	{
		id: "green",
		label: "Green",
		of: 99,
		color: "#1f9a55",
		foil: "#4bd08a",
		share: 0.05,
	},
	{
		id: "blue",
		label: "Blue",
		of: 199,
		color: "#2b67d1",
		foil: "#7fb0ff",
		share: 0.1,
	},
	{ id: "silver", label: "Silver", color: "#aeb8c2", share: 0.2 },
	{ id: "base", label: "Base", share: 1 },
];

export const cardTiersById = new Map(CARD_TIERS.map((t) => [t.id, t]));

// The version for the season ranked `rank` (1 is the best) of `total`.
export const tierForRank = (rank: number, total: number): CardTier => {
	if (rank <= 1) {
		return CARD_TIERS[0]!;
	}
	let upTo = 1;
	for (const tier of CARD_TIERS.slice(1, -1)) {
		upTo += Math.ceil(tier.share * total);
		if (rank <= upTo) {
			return tier;
		}
	}
	return CARD_TIERS.at(-1)!;
};

// A small fixed hash, so a numbered card's serial is the same on every device
// and every time it is shown.
const hash = (a: number, b: number) => {
	let h = 2166136261 ^ a;
	h = Math.imul(h, 16777619) ^ b;
	h = Math.imul(h ^ (h >>> 15), 2246822507);
	h = Math.imul(h ^ (h >>> 13), 3266489909);
	return (h ^ (h >>> 16)) >>> 0;
};

export const tierShown = (
	tier: CardTier,
	pid: number,
	season: number,
): CardTierShown => ({
	id: tier.id,
	label: tier.label,
	color: tier.color,
	foil: tier.foil ?? tier.color,
	of: tier.of,
	serial: tier.of === undefined ? undefined : (hash(pid, season) % tier.of) + 1,
});
