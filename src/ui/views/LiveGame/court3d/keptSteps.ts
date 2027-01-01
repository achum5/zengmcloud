// (A stretch kept: when, how many steps of each foot, and how many of them go
// round somebody's leg - then each step, and which those are, each with how
// far: see FootStep.round.)
export const KEPT_SPAN = 6;
export const KEPT_STEP = 5;
export const KEPT_ROUND = 2;
// (A man's stretches as kept - see KeptSteps - and where each is in them.)
export const keptStepsOf = (
	a: Float64Array,
): { a: Float64Array; at: Map<string, number> } => {
	const at = new Map<string, number>();
	for (let i = 0; i < a.length;) {
		at.set(`${a[i]}|${a[i + 1]}`, i);
		i +=
			KEPT_SPAN +
			KEPT_STEP * (a[i + 2]! + a[i + 3]!) +
			KEPT_ROUND * a[i + 4]! +
			a[i + 5]!;
	}
	return { a, at };
};
