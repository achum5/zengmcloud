// Symmetric motion windows around the current frame, in milliseconds.
// The center sample is at index TIP_HS.length.
export const TIP_HS = [200, 300, 400] as const;
const TIP_SHARE = 0.42;
const TIP_MOST = 10;
const TIP_STEP = 0.45;

const clamp = (u: number) => Math.max(0, Math.min(1, u));
const ease = (x: number) => {
	const u = clamp(x);
	return u * u * (3 - 2 * u);
};

export const leanFromSamples = (
	xs: Float64Array,
	ys: Float64Array,
	near: number,
	gravity: number,
): [number, number] | undefined => {
	const n = TIP_HS.length;
	const first = TIP_HS[0];
	if (near <= first) {
		return undefined;
	}
	let ax = 0;
	let ay = 0;
	let total = 0;
	// Only include windows entirely on this side of a discontinuity.
	// Bring each longer estimate in over 100 ms so changing the number
	// of usable windows cannot abruptly change the direction of lean.
	for (let j = 0; j < n; j++) {
		const h = TIP_HS[j]!;
		if (near <= h) {
			break;
		}
		const weight = j === 0 ? 1 : ease((near - h) / 100);
		const a = n - 1 - j;
		const b = n + 1 + j;
		const seconds = h / 1000;
		const scale = weight / (seconds * seconds);
		ax += (xs[a]! + xs[b]! - 2 * xs[n]!) * scale;
		ay += (ys[a]! + ys[b]! - 2 * ys[n]!) * scale;
		total += weight;
	}
	ax /= total;
	ay /= total;
	const pace =
		Math.hypot(xs[n + 1]! - xs[n - 1]!, ys[n + 1]! - ys[n - 1]!) /
		((2 * first) / 1000);
	const effort = TIP_STEP + (1 - TIP_STEP) * clamp((pace - 4) / 6);
	const fade = ease((near - first) / (TIP_HS[n - 1]! - first));
	const acceleration = Math.hypot(ax, ay);
	const angle =
		effort *
		fade *
		Math.min(
			TIP_MOST,
			(TIP_SHARE * Math.atan(acceleration / gravity) * 180) / Math.PI,
		);
	if (angle <= 0.3) {
		return undefined;
	}
	// Ease away from the noise floor without changing full-strength lean.
	const scale = (angle * ease((angle - 0.3) / 0.3)) / acceleration;
	return [ax * scale, ay * scale];
};
