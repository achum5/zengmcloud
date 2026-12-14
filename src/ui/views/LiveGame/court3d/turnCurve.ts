// Angular displacement per beat. At a reversal the hips have to stop.
// Otherwise the harmonic mean gives both neighboring intervals the same
// boundary speed, limited to twice the slower interval's average speed.
const slope = (a: number, b: number) => (a * b > 0 ? (2 * a * b) / (a + b) : 0);

// Cubic Hermite displacement through one beat. Pass shortest signed
// angular differences so crossing +/- pi behaves like any other turn.
export const turnOffset = (
	before: number,
	during: number,
	after: number,
	u: number,
): number => {
	const v = 1 - u;
	return (
		during * u * u * (3 - 2 * u) +
		u * v * (v * slope(before, during) - u * slope(during, after))
	);
};

const TAU = Math.PI * 2;
export const wrapAngle = (d: number) => d - Math.round(d / TAU) * TAU;

export const turnBetween = (
	prev: number,
	a: number,
	b: number,
	next: number,
	u: number,
) =>
	a + turnOffset(wrapAngle(a - prev), wrapAngle(b - a), wrapAngle(next - b), u);
