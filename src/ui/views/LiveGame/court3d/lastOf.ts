// THE LAST OF A LIST IN ORDER at or before a moment, by halves.

// Index of the last item with key <= t (items sorted by key), or -1.
export const lastIndex = <T>(
	list: T[],
	t: number,
	key: (x: T) => number,
): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (key(list[mid]!) <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// The same for lists ordered by the first value in each pair.
export const lastFirst = (
	list: readonly { readonly 0: number }[],
	t: number,
): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]![0] <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// The same for a list of what starts at `t0`.
export const lastT0 = (list: readonly { t0: number }[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t0 <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};
