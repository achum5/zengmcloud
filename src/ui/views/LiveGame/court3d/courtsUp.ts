// EVERY 3D PICTURE UP, by the game it is of (see Court3D): nothing is
// staged ahead beside one - a page and a worker staging are each heavy, and
// on a phone the two together came to more than the browser lets a page
// have (Ben's iPhone 15, 12-16).
const up = new Map<symbol, number | undefined>();
const told = new Set<() => void>();
export const courtUp = (gid: number | undefined): (() => void) => {
	const me = Symbol("court");
	up.set(me, gid);
	for (const fn of told) {
		fn();
	}
	return () => {
		up.delete(me);
		for (const fn of told) {
			fn();
		}
	};
};
export const courtsUp = (): (number | undefined)[] => [...up.values()];
export const onCourts = (fn: () => void): (() => void) => {
	told.add(fn);
	return () => {
		told.delete(fn);
	};
};
