type HeightKeys = readonly (readonly [number, number])[];

// Share vertical speed between adjacent falling segments. The weighted
// harmonic mean respects unequal key spacing and stays within the drop.
// At the apex or a true hold the vertical speed is zero.
const descent = (keys: HeightKeys, i: number): number => {
	const before = keys[i - 1];
	const after = keys[i + 1];
	if (!before || !after) {
		return 0;
	}
	const [t, z] = keys[i]!;
	const a = t - before[0];
	const b = after[0] - t;
	if (a <= 0 || b <= 0 || z >= before[1] || z <= after[1]) {
		return 0;
	}
	const incoming = (z - before[1]) / a;
	const outgoing = (after[1] - z) / b;
	return (3 * (a + b)) / ((a + 2 * b) / incoming + (2 * a + b) / outgoing);
};

export const dunkHeight = (keys: HeightKeys, phase: number): number => {
	for (let i = 1; i < keys.length; i++) {
		const [end, top] = keys[i]!;
		if (phase > end) {
			continue;
		}
		const [start, base] = keys[i - 1]!;
		const span = end - start;
		if (span <= 0 || phase === end) {
			return top;
		}
		const u = Math.max(0, (phase - start) / span);
		const delta = top - base;
		if (delta >= 0) {
			// Preserve the rise and lob timing.
			return base + delta * Math.sin((u * Math.PI) / 2);
		}
		const incoming = span * descent(keys, i - 1);
		if (top === 0) {
			// Landing absorbs the remaining velocity. With no incoming
			// speed this is the usual constant-acceleration fall.
			return base + u * (incoming + u * (delta - incoming));
		}
		const outgoing = span * descent(keys, i);
		return (
			base +
			delta * u * u * (3 - 2 * u) +
			u * (1 - u) * ((1 - u) * incoming - u * outgoing)
		);
	}
	return 0;
};
