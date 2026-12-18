import type { RatingKey } from "../../../common/types.basketball.ts";

// See analysis/player-ovr-basketball. Each rating's weight in ovr, and the typical value that's subtracted from it before weighting. Kept in this order so the sum in ovr is the same as when it was written out, including floating point rounding.
export const OVR_WEIGHTS: Record<RatingKey, { weight: number; mean: number }> =
	{
		hgt: { weight: 0.159, mean: 47.5 },
		stre: { weight: 0.0777, mean: 50.2 },
		spd: { weight: 0.123, mean: 50.8 },
		jmp: { weight: 0.051, mean: 48.7 },
		endu: { weight: 0.0632, mean: 39.9 },
		ins: { weight: 0.0126, mean: 42.4 },
		dnk: { weight: 0.0286, mean: 49.5 },
		ft: { weight: 0.0202, mean: 47.0 },
		tp: { weight: 0.0726, mean: 47.1 },
		oiq: { weight: 0.133, mean: 46.8 },
		diq: { weight: 0.159, mean: 46.7 },
		drb: { weight: 0.059, mean: 54.8 },
		pss: { weight: 0.062, mean: 51.3 },
		fg: { weight: 0.01, mean: 47.0 },
		reb: { weight: 0.01, mean: 51.4 },
	};

const OVR_WEIGHTS_ENTRIES = Object.entries(OVR_WEIGHTS) as [
	RatingKey,
	{ weight: number; mean: number },
][];

// From the weighted sum to the ovr shown.
const ovrOfSum = (r: number): number => {
	r += 48.5;

	// Fudge factor to keep ovr ratings the same as they used to be (back before 2018 ratings rescaling)
	// +8 at 68
	// +4 at 50
	// -5 at 42
	// -10 at 31
	let fudgeFactor = 0;
	if (r >= 68) {
		fudgeFactor = 8;
	} else if (r >= 50) {
		fudgeFactor = 4 + (r - 50) * (4 / 18);
	} else if (r >= 42) {
		fudgeFactor = -5 + (r - 42) * (9 / 8);
	} else if (r >= 31) {
		fudgeFactor = -5 - (42 - r) * (5 / 11);
	} else {
		fudgeFactor = -10;
	}

	const val = Math.round(r + fudgeFactor);

	if (val > 100) {
		return 100;
	}
	if (val < 0) {
		return 0;
	}

	return val;
};

const ovr = (ratings: Record<RatingKey, number>): number => {
	let r = 0;
	for (const [key, { weight, mean }] of OVR_WEIGHTS_ENTRIES) {
		r += weight * (ratings[key] - mean);
	}
	return ovrOfSum(r);
};

// ovr of ratings kept as plain numbers, in the order of `keys`: the same sum,
// in the same order, so exactly the same ovr.
export const ovrOfValues = (keys: readonly RatingKey[]) => {
	const index = OVR_WEIGHTS_ENTRIES.map(([key]) => keys.indexOf(key));
	if (index.includes(-1)) {
		throw new Error("ovrOfValues needs every rating");
	}
	const weights = OVR_WEIGHTS_ENTRIES.map(([, { weight }]) => weight);
	const means = OVR_WEIGHTS_ENTRIES.map(([, { mean }]) => mean);
	return (values: ArrayLike<number>): number => {
		let r = 0;
		for (let j = 0; j < index.length; j++) {
			r += weights[j]! * (values[index[j]!]! - means[j]!);
		}
		return ovrOfSum(r);
	};
};

export default ovr;
