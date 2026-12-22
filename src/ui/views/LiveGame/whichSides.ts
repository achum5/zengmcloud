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
	return filled({ slots, many, games, ok: (gid) => free(gid, slots), swap });
};

// The empty places filled with the most exciting there are - and, if it may
// be (`swap`), the least exciting of them changed for one with far more in it.
const filled = ({
	slots,
	many,
	games,
	ok,
	keep,
	swap,
}: {
	slots: (number | undefined)[];
	many: number;
	games: readonly SideGame[];
	ok: (gid: number) => boolean;
	// Not that one.
	keep?: number;
	swap: boolean;
}): number[] => {
	const rest = games
		.filter(({ gid }) => ok(gid))
		.toSorted((a, b) => b.heat - a.heat);
	for (let i = 0; i < many; i++) {
		slots[i] ??= rest.shift()?.gid;
	}
	const best = rest[0];
	if (swap && best) {
		const least = leastOf(slots, games, keep);
		const heat = heatIn(games, slots[least]);
		if (best.heat > FAR_MORE * heat && best.heat > heat + FAR_MORE_BY) {
			slots[least] = best.gid;
		}
	}
	return slots.filter((gid) => gid !== undefined);
};

const heatIn = (games: readonly SideGame[], gid: number | undefined) =>
	games.find((game) => game.gid === gid)?.heat ?? 0;

// Where the least exciting of them is.
const leastOf = (
	slots: readonly (number | undefined)[],
	games: readonly SideGame[],
	keep?: number,
) => {
	let least = keep !== undefined && slots[0] === keep ? 1 : 0;
	for (let i = least + 1; i < slots.length; i++) {
		if (
			slots[i] !== keep &&
			heatIn(games, slots[i]) < heatIn(games, slots[least])
		) {
			least = i;
		}
	}
	return least;
};

// THE QUAD BOX's: the one chosen (`on`) and the most exciting of the rest, all
// of a size. Choosing one that is in it moves nothing; one that isn't takes an
// empty place, or the least exciting one's, and is never changed for another.
export const whichInQuad = ({
	was,
	on,
	games,
	many,
	swap = false,
}: {
	was: readonly number[];
	on: number | undefined;
	games: readonly SideGame[];
	many: number;
	swap?: boolean;
}): number[] => {
	const here = (gid: number) => games.some((game) => game.gid === gid);
	const slots: (number | undefined)[] = was
		.slice(0, many)
		.map((gid) => (here(gid) ? gid : undefined));
	while (slots.length < many) {
		slots.push(undefined);
	}
	if (on !== undefined && here(on) && !slots.includes(on)) {
		const empty = slots.indexOf(undefined);
		slots[empty < 0 ? leastOf(slots, games) : empty] = on;
	}
	return filled({
		slots,
		many,
		games,
		ok: (gid) => !slots.includes(gid),
		keep: on,
		swap,
	});
};
