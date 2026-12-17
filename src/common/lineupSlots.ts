// A STARTING FIVE AS IT IS SHOWN: 1 to 5 left to right, the point guard's
// end to the center's, by each man's position (PG 1, G, SG 2, GF, SF 3, F,
// PF 4, FC, C 5). Two at one position keep the lineup's own order. Only the
// showing: the lineup itself (rosterOrder) is left as it is.

const SLOT: Record<string, number> = {
	PG: 1,
	G: 1.5,
	SG: 2,
	GF: 2.5,
	SF: 3,
	F: 3.5,
	PF: 4,
	FC: 4.5,
	C: 5,
};

export const lineupSlotOrder = <T>(
	players: readonly T[],
	posOf: (p: T) => string | undefined,
): T[] =>
	players
		.map((p, i) => ({ p, i, slot: SLOT[posOf(p) ?? ""] ?? 3 }))
		.sort((a, b) => a.slot - b.slot || a.i - b.i)
		.map(({ p }) => p);
