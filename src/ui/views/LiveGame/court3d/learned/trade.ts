// TWO OF THE DEFENSE TRADE MEN. The net lays a play with a man on each of the five
// all the way: whoever he is. Where the game has two of them trade on the way to it
// (`switched`), the one on the first man goes over to the second's as they are
// nearest each other about then - the screen, most often - and the other the other
// way, each by his own side of the other.

// (When, tenths either side of when the game has it; and this much farther apart,
// ft, is as good as a tenth nearer to it.)
const ABOUT = 40;
const SOON = 0.08;
// (How fast they cross, ft a tenth at the fastest of it, and no quicker than in so
// many tenths; each so far off the line between them, ft.)
const CROSS = 0.95;
const QUICKEST = 5;
const BESIDE = 1.25;

export const tradePlaces = (
	xy: readonly Float32Array[],
	a: number,
	b: number,
	at: number,
): number | undefined => {
	const n = xy.length - 1;
	const off = (k: number): [number, number] => {
		const q = xy[k]!;
		return [q[2 * b]! - q[2 * a]!, q[2 * b + 1]! - q[2 * a + 1]!];
	};
	const longOf = (ft: number) =>
		Math.max(QUICKEST, Math.ceil((1.5 * ft) / CROSS));
	let when: number | undefined;
	let least = Infinity;
	for (
		let k = Math.max(0, Math.ceil(at - ABOUT));
		k <= Math.min(n, at + ABOUT);
		k++
	) {
		const ft = Math.hypot(...off(k));
		const half = longOf(ft) / 2;
		const cost = ft + SOON * Math.abs(k - at);
		if (k - half >= 0 && k + half < n && cost < least) {
			least = cost;
			when = k;
		}
	}
	if (when === undefined) {
		return undefined;
	}
	const long = longOf(Math.hypot(...off(when)));
	const from = Math.ceil(when - long / 2);
	// (Round each other the way the two of them are turning already.)
	const [x0, y0] = off(from);
	const [x1, y1] = off(Math.min(n, from + long));
	const side = x0 * y1 - y0 * x1 > 0 ? -1 : 1;
	for (let k = from; k <= n; k++) {
		const u = Math.min(1, (k - from) / long);
		const s = u * u * (3 - 2 * u);
		const [dx, dy] = off(k);
		const ft = Math.max(0.01, Math.hypot(dx, dy));
		const wide = (side * BESIDE * 4 * s * (1 - s)) / ft;
		const q = xy[k]!;
		const mx = dx * s - dy * wide;
		const my = dy * s + dx * wide;
		q[2 * a]! += mx;
		q[2 * a + 1]! += my;
		q[2 * b]! -= mx;
		q[2 * b + 1]! -= my;
	}
	return when;
};
