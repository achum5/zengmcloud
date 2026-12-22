// A CITY'S FILE (tools/court3d-city/bake.py makes it, off the real map): a
// header, then its parts as the graphics card takes them - nothing here
// reads them a building at a time.

export type CityShot = {
	// (ms) How long it is on.
	ms: number;
	// The camera, from here to there; what it looks at, from here to there
	// (metres: x east, y north, z up).
	from: [number, number, number];
	to: [number, number, number];
	look: [number, number, number];
	lookTo: [number, number, number];
	// Degrees across the picture.
	fov: number;
};

// (The third: the first so many of its numbers each kept as its difference
// from the last one's number that many on - a wall's start from the end of
// the wall before it.)
type Fields = [size: number, many: number, on?: number][];

type Part =
	| "walls"
	| "roofs"
	| "roofFaces"
	| "solids"
	| "ground"
	| "far"
	| "trees"
	| "cars"
	| "lights"
	| "towns"
	| "nearPic"
	| "farPic"
	| "farShape";

export type CityHead = {
	v: number;
	name: string;
	lat: number;
	lon: number;
	// The near ground: its middle, half its width, points a side.
	near: [number, number, number, number];
	// The far ground: half its width, points a side.
	far: [number, number];
	base: number;
	// Desert to forest, 0 to 1: how green what grows by itself is.
	wild?: number;
	sea: boolean;
	shots: CityShot[];
	// What its sky is like (`fog`: how often it has fog low over the water; `clear`:
	// how clear its air is).
	sky: { fog?: number; clear?: number };
	// Its weather, January to December: the mean temperature (C), what falls
	// (mm a day), cloud and snow lying (shares).
	climate: [number, number, number, number][];
	// The near ground's bounds, left out of the far one (x0, y0, x1, y1).
	hole: [number, number, number, number];
	// Where each part is, how long, and - one packed (see bake.py rec) - its
	// numbers: how many bytes each, how many of them, in turn.
	at: Record<Part, [number, number, Fields?]>;
};

export type City = { head: CityHead; part: (name: Part) => Uint8Array };

export const readCity = (buf: ArrayBuffer): City => {
	const n = new DataView(buf).getUint32(0, true);
	const head = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 4, n)),
	) as CityHead;
	return {
		head,
		part: (name) => {
			const [at, len, fields] = head.at[name];
			const raw = new Uint8Array(buf, 4 + n + at, len);
			return fields ? unpacked(raw, fields) : raw;
		},
	};
};

// A part's numbers put back as the card takes them: each was kept as its
// difference from the last, a byte's place at a time.
const unpacked = (raw: Uint8Array, fields: Fields) => {
	const stride = fields.reduce((n, [size, many]) => n + size * many, 0);
	const n = raw.length / stride;
	const out = new Uint8Array(raw.length);
	let put = 0;
	for (const [size, many, on = 0] of fields) {
		// (Those kept from another's last: after that other.)
		for (let k = 0; k < many; k++) {
			const c = (k + on) % many;
			const from = (put + c * size) * n;
			const mine = put + c * size;
			const theirs = c < on ? mine + on * size : mine;
			let v = 0;
			for (let i = 0; i < n; i++) {
				const at = i * stride;
				for (let b = 0; b < size; b++) {
					v += raw[from + b * n + i]! * 2 ** (8 * b);
				}
				for (let b = 0; b < size; b++) {
					out[at + mine + b] = v / 2 ** (8 * b);
				}
				v = 0;
				for (let b = 0; b < size; b++) {
					v += out[at + theirs + b]! * 2 ** (8 * b);
				}
			}
		}
		put += size * many;
	}
	return out;
};
