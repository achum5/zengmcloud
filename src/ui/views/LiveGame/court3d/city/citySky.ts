// THE LIGHT OVER A CITY: where the sun is at the game's own tip (its date,
// its hour, the city's place on the map), and what that does to the sky, the
// air and the streets.

export type V3 = [number, number, number];

const RAD = Math.PI / 180;

// The sun's way (x east, y north, z up) over a place at a moment (UTC ms):
// the usual low-precision almanac, good to a hundredth of a degree.
export const sunAt = (ms: number, lat: number, lon: number): V3 => {
	const d = ms / 86_400_000 - 10_957.5;
	const g = (357.529 + 0.985_600_28 * d) * RAD;
	const l =
		(280.459 +
			0.985_647_36 * d +
			1.915 * Math.sin(g) +
			0.02 * Math.sin(2 * g)) *
		RAD;
	const e = 23.439 * RAD;
	const ra = Math.atan2(Math.cos(e) * Math.sin(l), Math.cos(l));
	const dec = Math.asin(Math.sin(e) * Math.sin(l));
	const lst = (280.460_61 + 360.985_647_366 * d + lon) * RAD;
	const h = lst - ra;
	const p = lat * RAD;
	return [
		-Math.cos(dec) * Math.sin(h),
		Math.sin(dec) * Math.cos(p) - Math.cos(dec) * Math.sin(p) * Math.cos(h),
		Math.sin(dec) * Math.sin(p) + Math.cos(dec) * Math.cos(p) * Math.cos(h),
	];
};

export type Weather = {
	// 0 clear to 1 overcast.
	cloud: number;
	rain: number;
	snow: number;
	// Snow lying.
	lying: number;
	// Low fog.
	fog: number;
};
export const FINE: Weather = {
	cloud: 0.25,
	rain: 0,
	snow: 0,
	lying: 0,
	fog: 0,
};

// THE NIGHT'S WEATHER: one drawn off the city's own month - the same for the
// same game (`draw`: numbers from 0 to 1 that go by the game). (Its share of
// hours with something falling, near enough: this much for each mm a day.)
const WET = 0.034;
export const weatherOf = (
	[temp, mm, cloudy, white]: readonly [number, number, number, number],
	fogs: number,
	draw: (k: number) => number,
): Weather => {
	const c = Math.min(0.95, Math.max(0.05, cloudy));
	const cloud = draw(1) ** ((1 - c) / c);
	const t = temp + (draw(2) + draw(3) - 1) * 9;
	if (draw(4) < Math.min(0.35, mm * WET)) {
		const much = 0.35 + 0.65 * draw(5);
		return {
			cloud: 0.88 + 0.12 * draw(6),
			rain: t > 1 ? much : 0,
			snow: t > 1 ? 0 : much,
			lying: t > 1 ? 0 : 0.5 + 0.5 * draw(7),
			fog: 0,
		};
	}
	return {
		cloud,
		rain: 0,
		snow: 0,
		// (Twice the map's share: that is over its whole square, shade and
		// slope and street; a city is seen white more nights than that.)
		lying: t < 4 && draw(7) < white * 2 ? 0.45 + 0.5 * draw(8) : 0,
		fog: draw(9) < fogs ? 0.3 + 0.4 * draw(10) : 0,
	};
};
// How far in leaf its trees are: bare below a few degrees, full by 14.
export const leavesOf = (temp: number) =>
	Math.min(1, Math.max(0, (temp - 4) / 9));
// The height snow lies from on the mountains (metres over the sea), of a month
// at `temp` in a city at `base`: it is 6.5 degrees colder a kilometre up.
export const snowFromOf = (temp: number, base: number) =>
	base + (Math.max(0, temp + 3) / 6.5) * 1000;

export type Light = {
	// Toward what lights it (the sun; at night, the moon), and its color.
	dir: V3;
	sun: V3;
	// The sky overhead, at the horizon, and where the sun is or went down.
	zenith: V3;
	horizon: V3;
	glow: V3;
	// How lit the city's own lights are, 0 to 1.
	night: number;
	exposure: number;
	// Metres the air lets through (a third left).
	air: number;
};

// By the sun's height (degrees): [height, sun, zenith, horizon, glow, night,
// exposure].
const KEYS: [number, V3, V3, V3, V3, number, number][] = [
	[
		-18,
		[0, 0, 0],
		[0.0035, 0.007, 0.02],
		[0.014, 0.02, 0.042],
		[0, 0, 0],
		1,
		1.55,
	],
	[
		-9,
		[0, 0, 0],
		[0.009, 0.02, 0.06],
		[0.035, 0.05, 0.1],
		[0.1, 0.045, 0.03],
		1,
		1.5,
	],
	[
		-4.5,
		[0, 0, 0],
		[0.04, 0.075, 0.18],
		[0.17, 0.16, 0.22],
		[0.6, 0.24, 0.1],
		0.95,
		1.3,
	],
	[
		-1,
		[0.12, 0.04, 0.015],
		[0.1, 0.17, 0.35],
		[0.42, 0.33, 0.34],
		[1.3, 0.55, 0.22],
		0.65,
		1.1,
	],
	[
		3,
		[1.5, 0.72, 0.32],
		[0.15, 0.26, 0.5],
		[0.6, 0.5, 0.45],
		[1.1, 0.6, 0.3],
		0.25,
		1,
	],
	[
		10,
		[3.3, 2.2, 1.3],
		[0.16, 0.31, 0.62],
		[0.55, 0.62, 0.7],
		[0.5, 0.35, 0.2],
		0.04,
		0.86,
	],
	[
		30,
		[4.1, 3.5, 2.8],
		[0.13, 0.3, 0.66],
		[0.5, 0.64, 0.8],
		[0.2, 0.18, 0.14],
		0,
		0.74,
	],
	[
		90,
		[4.3, 3.9, 3.3],
		[0.12, 0.29, 0.68],
		[0.5, 0.65, 0.82],
		[0.15, 0.14, 0.12],
		0,
		0.7,
	],
];

const mix = (a: V3, b: V3, u: number): V3 => [
	a[0] + (b[0] - a[0]) * u,
	a[1] + (b[1] - a[1]) * u,
	a[2] + (b[2] - a[2]) * u,
];
const lerp = (a: number, b: number, u: number) => a + (b - a) * u;

export const lightOf = (sunDir: V3, w: Weather, clear = 1): Light => {
	const alt = Math.asin(Math.max(-1, Math.min(1, sunDir[2]))) / RAD;
	let k = 0;
	while (k < KEYS.length - 2 && alt > KEYS[k + 1]![0]) {
		k += 1;
	}
	const [a0, s0, z0, h0, g0, n0, e0] = KEYS[k]!;
	const [a1, s1, z1, h1, g1, n1, e1] = KEYS[k + 1]!;
	const u = Math.max(0, Math.min(1, (alt - a0) / (a1 - a0)));
	const grey = Math.max(0, (w.cloud - 0.55) / 0.45);
	const dull = (c: V3): V3 => {
		const l = c[0] * 0.3 + c[1] * 0.55 + c[2] * 0.15;
		return mix(c, [l * 0.95, l, l * 1.06], grey * 0.85);
	};
	const sun = mix(s0, s1, u).map((v) => v * (1 - grey * 0.94)) as V3;
	const night = lerp(n0, n1, u);
	// (Down: a moon, faint, over the shoulder.)
	const moon = alt < -2;
	return {
		dir: moon
			? [0.42, -0.5, 0.76]
			: [sunDir[0], sunDir[1], Math.max(0.035, sunDir[2])],
		sun: moon ? [0.012, 0.016, 0.026] : sun,
		zenith: mix(dull(mix(z0, z1, u)), dull(mix(h0, h1, u)), grey * 0.6),
		horizon: dull(mix(h0, h1, u)),
		glow: mix(g0, g1, u).map((v) => v * (1 - grey * 0.9)) as V3,
		night: Math.max(night, grey * 0.22),
		exposure: lerp(e0, e1, u) * (1 + grey * 0.12),
		air:
			clear *
			lerp(
				lerp(42_000, 14_000, w.cloud * w.cloud),
				4200,
				Math.max(w.rain, w.snow) * 0.8,
			),
	};
};
