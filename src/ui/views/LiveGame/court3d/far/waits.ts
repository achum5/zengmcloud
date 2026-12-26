// SO MANY WAITS, MANY OF THEM SHORT AND A FEW LONG (ms), as the 3D log is to
// have them: what they are as a rule, what one in ten is longer than, how many
// are long, and the longest.
const LONG_MS = 5;
export type Waits = { add: (ms: number) => void; told: () => string };
export const makeWaits = (): Waits => {
	const all: number[] = [];
	return {
		add: (ms) => {
			all.push(ms);
		},
		told: () => {
			all.sort((a, b) => a - b);
			const of = (share: number) =>
				(all[Math.floor((all.length - 1) * share)] ?? 0).toFixed(1);
			const text = `${of(0.5)} ms, one in ten ${of(0.9)}, ${all.filter((ms) => ms > LONG_MS).length} over ${LONG_MS}, at the most ${Math.round(all.at(-1) ?? 0)}`;
			all.length = 0;
			return text;
		},
	};
};
