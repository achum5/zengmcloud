import type { Pt } from "../geometry.ts";

// Mean acceleration while the foot supports the body. The path is sampled
// on a fixed grid, but touchdown and lift-off almost never land on it.
// Integrate each overlapping piece of the linear acceleration curve,
// including partial cells at both ends. Outside the path there is no load.
export const supportLoad = (
	start: number,
	end: number,
	from: number,
	to: number,
	grid: number,
	sample: (index: number) => Pt,
): Pt => {
	let t = Math.max(from, start);
	const stop = Math.min(to, end);
	if (t > stop || to <= from) {
		return { x: 0, y: 0 };
	}
	let i = Math.min(
		Math.floor((t - from) / grid),
		Math.ceil((to - from) / grid) - 1,
	);
	let a = sample(i);
	let x = 0;
	let y = 0;
	do {
		const left = from + i * grid;
		const right = Math.min(to, from + (i + 1) * grid);
		const b = sample(++i);
		const until = Math.min(stop, right);
		// The midpoint gives the exact mean on a linear segment.
		const u = ((t - left) + (until - t) / 2) / (right - left);
		const weight = end === start ? 1 : (until - t) / (end - start);
		x += (a.x + (b.x - a.x) * u) * weight;
		y += (a.y + (b.y - a.y) * u) * weight;
		a = b;
		t = until;
	} while (t < stop);
	return { x, y };
};
