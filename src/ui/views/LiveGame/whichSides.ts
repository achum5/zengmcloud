// WHICH GAMES PLAY BESIDE THE ONE BEING WATCHED, on today's page (see
// SideGames.tsx): the most exciting of the rest. Once up, each keeps its
// place - a picture isn't taken away for one a little better - till its game
// is over, or it is gone to (the one left takes its place), or, now and then,
// till there is one with far more in it.

export type SideGame = {
	gid: number;
	// What there is in it to watch (common/liveDirector.ts heatOf).
	heat: number;
};

// (That much more in it.)
const FAR_MORE = 2;
const FAR_MORE_BY = 0.1;

export const whichSides = ({
	was,
	on,
	left,
	games,
	many,
	may = () => true,
	swap = false,
}: {
	was: readonly number[];
	// The one being watched, and the one it was before it.
	on: number;
	left?: number;
	// Those on now.
	games: readonly SideGame[];
	many: number;
	// Whether one can come up now.
	may?: (gid: number) => boolean;
	// Whether one with far more in it can have another's place now.
	swap?: boolean;
}): number[] => {
	if (many < 1) {
		return [];
	}
	const heats = new Map(games.map(({ gid, heat }) => [gid, heat]));
	const free = (gid: number | undefined, taken: readonly unknown[]) =>
		gid !== undefined &&
		gid !== on &&
		heats.has(gid) &&
		!taken.includes(gid) &&
		may(gid);
	const slots: (number | undefined)[] = [];
	for (const gid of was.slice(0, many)) {
		const stays = gid === on ? left : gid;
		slots.push(
			free(stays, slots) && !(gid === on && was.includes(stays!))
				? stays
				: undefined,
		);
	}
	const rest = games
		.filter(({ gid }) => free(gid, slots))
		.toSorted((a, b) => b.heat - a.heat);
	for (let i = 0; i < many; i++) {
		slots[i] ??= rest.shift()?.gid;
	}
	const best = rest[0];
	if (swap && best) {
		let least = 0;
		const heatAt = (i: number) => heats.get(slots[i]!) ?? 0;
		for (let i = 1; i < many; i++) {
			if (heatAt(i) < heatAt(least)) {
				least = i;
			}
		}
		if (
			best.heat > FAR_MORE * heatAt(least) &&
			best.heat > heatAt(least) + FAR_MORE_BY
		) {
			slots[least] = best.gid;
		}
	}
	return slots.filter((gid) => gid !== undefined);
};
