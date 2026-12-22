// WHO WAS ON THE FLOOR WHEN, as a game's row keeps it (Game.stints, see
// worker/util/gameTimeline.ts): per player, `pid, n,` then n pairs of
// `on, off`, whole seconds of game.

export type Stint = { pid: number; spans: [number, number][] };

export const decodeStints = (flat: readonly number[] | undefined): Stint[] => {
	const out: Stint[] = [];
	if (!flat) {
		return out;
	}
	let i = 0;
	while (i + 1 < flat.length) {
		const pid = flat[i]!;
		const n = flat[i + 1]!;
		if (i + 2 + 2 * n > flat.length) {
			break;
		}
		const spans: [number, number][] = [];
		for (let k = 0; k < n; k++) {
			spans.push([flat[i + 2 + 2 * k]!, flat[i + 3 + 2 * k]!]);
		}
		out.push({ pid, spans });
		i += 2 + 2 * n;
	}
	return out;
};
