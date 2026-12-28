// WHAT WAS WORKED OUT FOR THE VERY SAME, NOT WORKED OUT AGAIN. A shot's
// possession is laid out some half a dozen ways before one of them will do, each
// from the same moment: who stands where as they come up the floor, and which of
// the NBA's fives they come up as, came out the same every time - and every time
// all of theirs were gone through for it.
//
// The answers of `of` (a game: let go of with it), the last `most` of them, each by
// all it hangs on, written out. Read, not written on.
export const askedAgain = <T>(most: number) => {
	const kept = new WeakMap<object, Map<string, T>>();
	return (of: object, key: string, work: () => T): T => {
		let had = kept.get(of);
		if (!had) {
			had = new Map();
			kept.set(of, had);
		}
		const was = had.get(key);
		if (was !== undefined) {
			return was;
		}
		const now = work();
		if (had.size >= most) {
			// (The oldest.)
			had.delete(had.keys().next().value!);
		}
		had.set(key, now);
		return now;
	};
};
