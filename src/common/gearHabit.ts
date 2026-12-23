// The last season there is anything to go by: a season with no year, or one
// still to come, is dressed as this one.
export const GEAR_NOW = 2027;

// A number 0 - 1 from a name, the same every time.
export const roll = (seed: string): number => {
	let h = 2166136261;
	for (let i = 0; i < seed.length; i += 1) {
		h ^= seed.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
	h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// A HABIT OF HIS: a number 0 - 1 he keeps for years. He wears a piece in a
// season when his habit for it is under how common the piece then was - so
// he keeps it from one season to the next, takes it up as it catches on and
// drops it as it goes out - and about one season in ten he changes his mind:
// a new number from then on. Worked out from who he is and the season alone,
// the same on every device, nothing kept.
const CHANGES = 0.1;
const BACK = 30;
export const gearHabit = (
	pid: number,
	piece: string,
	season: number | undefined,
): number => {
	const s = Math.round(
		season === undefined || !Number.isFinite(season) ? GEAR_NOW : season,
	);
	for (let y = s; y > s - BACK; y--) {
		if (roll(`gear-change|${pid}|${piece}|${y}`) < CHANGES) {
			return roll(`gear-habit|${pid}|${piece}|${y}`);
		}
	}
	return roll(`gear-habit|${pid}|${piece}`);
};
