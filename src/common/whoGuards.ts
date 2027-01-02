// How big a man plays, by the position he is listed at: 0 a guard, 1 a forward, 2 a
// center.
const SIZE: Record<string, number> = {
	PG: 0,
	G: 0,
	SG: 0,
	GF: 0.5,
	SF: 1,
	F: 1,
	PF: 1.25,
	FC: 1.5,
	C: 2,
};
export const sizeOf = (pos: string | undefined): number => SIZE[pos ?? ""] ?? 1;

// WHO HAS WHOM on a trip, as a line of the play-by-play carries it (`guards`): the
// defenders, in the order of the men they have, by pid, the lowest first.
export const inOrder = (
	pairs: readonly (readonly [man: number, on: number])[],
) => pairs.toSorted((a, b) => a[0] - b[0]).map(([, on]) => on);

// Back to who is on each of `men` - if these are the men it was said of: each of
// the guards one of `against`, and nobody twice.
export const guardsOf = (
	guards: readonly number[] | undefined,
	men: readonly number[],
	against: readonly number[],
): Map<number, number> | undefined => {
	if (
		guards?.length !== men.length ||
		new Set(guards).size !== guards.length ||
		!guards.every((pid) => against.includes(pid))
	) {
		return undefined;
	}
	const byPid = men.toSorted((a, b) => a - b);
	return new Map(guards.map((on, i) => [byPid[i]!, on]));
};
