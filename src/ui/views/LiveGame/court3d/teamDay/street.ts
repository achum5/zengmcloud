import { makeCanvas, pen2d, type PicCanvas, type PicPen } from "../canvases.ts";

// WHAT GOES BY OUTSIDE A BUS, painted once: downtown's towers, the street's
// own buildings, what stands along its pavement (cars, lamps, trees) - each
// a strip that carries on round from its end to its start, drawn through the
// glass as far off as it is (see room.ts outsideOf). A picture and not
// worked out at each point of the glass: that was hundreds of steps a point,
// and a program that took a computer's software card minutes to make.
//
// (Each strip: how many feet of street it is, how many feet up it goes from
// the ground, and which rows of the picture, in parts of 448, it is on.)
export const STRIPS = {
	towers: { long: 2400, tall: 400, at: 0, high: 120 },
	houses: { long: 330, tall: 66, at: 124, high: 200 },
	curb: { long: 330, tall: 36, at: 328, high: 120 },
} as const;
export const STREET_ROWS = 448;
export type Strip = keyof typeof STRIPS;

type Pen = PicPen;

// (The same street each time.)
const dice = (seed: number) => {
	let s = seed;
	return () => {
		s = (Math.imul(s, 1664525) + 1013904223) | 0;
		return (s >>> 8) / 2 ** 24;
	};
};
const shaded = (hex: string, k: number) => {
	const v = Number.parseInt(hex.slice(1), 16);
	const c = [v >> 16, (v >> 8) & 255, v & 255].map((n) =>
		Math.max(0, Math.min(255, Math.round(n * k))),
	);
	return `rgb(${c.join(",")})`;
};
const pick = <T>(from: readonly T[], r: number): T =>
	from[Math.min(from.length - 1, Math.floor(r * from.length))]!;

// A strip's pen: feet along, and feet up from the ground.
const onStrip = (g: Pen, strip: Strip, W: number, H: number) => {
	const s = STRIPS[strip];
	const kx = W / s.long;
	const ky = ((s.high / STREET_ROWS) * H) / s.tall;
	g.setTransform(kx, 0, 0, -ky, 0, ((s.at + s.high) / STREET_ROWS) * H);
	return s;
};

const towers = (g: Pen, W: number, H: number) => {
	const { long } = onStrip(g, "towers", W, H);
	const r = dice(11);
	for (const back of [true, false]) {
		for (let x = 0; x < long - 60;) {
			const wide = 60 + 70 * r();
			const tall = back ? 120 + 260 * r() ** 2 : 60 + 130 * r();
			const color = pick(["#8d9aa6", "#a59c8e", "#7d8c9c", "#93887c"], r());
			g.fillStyle = shaded(color, back ? 1.05 : 0.92);
			g.fillRect(x, 0, Math.min(wide, long - x), tall);
			g.fillStyle = shaded(color, back ? 0.86 : 0.7);
			for (let z = 14; z < tall - 8; z += 13) {
				g.fillRect(x + 5, z, Math.min(wide, long - x) - 10, 6);
			}
			x += wide + (r() < 0.3 ? 40 * r() : 0);
		}
	}
};

const WALLS = [
	"#94573f",
	"#7f4a3a",
	"#b7a78c",
	"#a99f92",
	"#8f9499",
	"#c2b8a6",
	"#6d5a50",
];
const AWNINGS = ["#2f4a3a", "#7a2a2a", "#27364f", "#b9b2a2", "#3a3a3c"];
const houses = (g: Pen, W: number, H: number) => {
	const { long } = onStrip(g, "houses", W, H);
	const r = dice(5);
	for (let x = 0; x < long - 14;) {
		const wide = Math.min(30 + 26 * r(), long - x);
		if (r() < 0.12) {
			// (A lot between two of them, its fence.)
			g.fillStyle = "#6d6f6c";
			g.fillRect(x, 0, wide * 0.6, 6);
			x += wide * 0.6;
			continue;
		}
		const floors = 2 + Math.floor(3.2 * r());
		const tall = 13 + floors * 11;
		const wall = pick(WALLS, r());
		g.fillStyle = wall;
		g.fillRect(x, 0, wide, tall);
		// (Its weather: a little darker down it, here and there.)
		for (let i = 0; i < 14; i++) {
			g.fillStyle = `rgba(20,16,12,${0.03 + 0.04 * r()})`;
			g.fillRect(x + wide * r() * 0.9, 13, 1 + 4 * r(), tall - 13);
		}
		// Its cornice, and the shade under it.
		g.fillStyle = shaded(wall, 1.22);
		g.fillRect(x, tall - 2, wide, 2);
		g.fillStyle = shaded(wall, 0.62);
		g.fillRect(x, tall - 3, wide, 1);
		// Its windows: each in its frame, its sill, a blind down some.
		const n = Math.max(2, Math.round(wide / 9));
		const step = wide / n;
		for (let f = 0; f < floors; f++) {
			const z = 16 + f * 11;
			for (let i = 0; i < n; i++) {
				const wx = x + (i + 0.5) * step - 2;
				g.fillStyle = shaded(wall, 1.25);
				g.fillRect(wx - 0.5, z - 0.7, 5, 7.4);
				g.fillStyle = pick(["#34424f", "#4a5f73", "#8ea9bf", "#2a343e"], r());
				g.fillRect(wx, z, 4, 6);
				if (r() < 0.4) {
					g.fillStyle = "#cfc8b8";
					g.fillRect(wx, z + 6 - 4 * r(), 4, 4 * r());
				}
				g.fillStyle = shaded(wall, 0.8);
				g.fillRect(wx, z + 2.8, 4, 0.35);
			}
		}
		// Its shop: glass between posts, a door, an awning, its sign.
		g.fillStyle = shaded(wall, 0.55);
		g.fillRect(x, 0, wide, 12.6);
		const shop = 0.45 + 0.4 * r();
		for (let i = 0; i < 3; i++) {
			const sx = x + 1.2 + (i * (wide - 2)) / 3;
			const sw = (wide - 2) / 3 - 0.8;
			g.fillStyle = i === 1 ? "#2b3036" : shaded("#8b8674", shop);
			g.fillRect(sx, 1.4, sw, 7.6);
			g.fillStyle = "rgba(190,210,225,0.28)";
			g.fillRect(sx, 5, sw * 0.5, 4);
		}
		const sign = pick(AWNINGS, r());
		g.fillStyle = sign;
		g.fillRect(x + 1, 9, wide - 2, 2.8);
		g.fillStyle = shaded(sign, 0.6);
		g.fillRect(x + 1, 8.6, wide - 2, 0.6);
		x += wide;
	}
};

const car = (g: Pen, x: number, paint: string, van: boolean) => {
	const roof = van ? 6.2 : 4.7;
	g.fillStyle = "rgba(10,10,12,0.75)";
	g.fillRect(x - 7.4, 0, 14.8, 0.7);
	g.fillStyle = shaded(paint, 0.72);
	g.beginPath();
	g.moveTo(x - 7.8, 0.8);
	g.lineTo(x + 7.8, 0.8);
	g.lineTo(x + 7.7, 2.6);
	g.lineTo(x + (van ? 6.9 : 4.6), 3.1);
	g.lineTo(x + (van ? 5 : 2.4), roof);
	g.lineTo(x - (van ? 7 : 3.6), roof);
	g.lineTo(x - (van ? 7.5 : 6), 3.2);
	g.lineTo(x - 7.8, 2.9);
	g.closePath();
	g.fill();
	g.fillStyle = paint;
	g.fillRect(x - 7.7, 1.9, 15.4, 0.9);
	g.fillRect(x - (van ? 7 : 3.5), roof - 0.4, van ? 12 : 5.9, 0.4);
	g.fillStyle = "#222b33";
	g.beginPath();
	g.moveTo(x - (van ? 6.6 : 5.2), 3.2);
	g.lineTo(x + (van ? 6 : 3.9), 3.2);
	g.lineTo(x + (van ? 4.6 : 2.1), roof - 0.5);
	g.lineTo(x - (van ? 6.4 : 3.4), roof - 0.5);
	g.closePath();
	g.fill();
	g.fillStyle = shaded(paint, 0.7);
	g.fillRect(x - 0.8, 3.1, 0.35, roof - 3.4);
	for (const w of [-4.9, 4.9]) {
		g.fillStyle = "#141516";
		g.beginPath();
		g.arc(x + w, 1.1, 1.1, 0, 2 * Math.PI);
		g.fill();
		g.fillStyle = "#8d9194";
		g.beginPath();
		g.arc(x + w, 1.1, 0.6, 0, 2 * Math.PI);
		g.fill();
	}
};
const tree = (g: Pen, x: number, r: () => number) => {
	const z = 15 + 4 * r();
	const R = 7 + 2.5 * r();
	g.fillStyle = "#4d4137";
	g.fillRect(x - 0.4, 0, 0.8, z);
	// (Its leaves a clump at a time, those low and behind the darkest.)
	for (let i = 0; i < 90; i++) {
		const a = 2 * Math.PI * r();
		const d = R * Math.sqrt(r()) * 0.86;
		const up = (d * Math.sin(a)) / R;
		const light = 0.62 + 0.3 * (i / 90) + 0.28 * up + 0.12 * r();
		g.fillStyle = shaded(pick(["#4f6a32", "#5c7a38", "#6d8640"], r()), light);
		g.beginPath();
		g.arc(
			x + d * Math.cos(a),
			z + d * Math.sin(a) * 0.85,
			0.9 + 1.3 * r(),
			0,
			2 * Math.PI,
		);
		g.fill();
	}
};
const curb = (g: Pen, W: number, H: number) => {
	const { long } = onStrip(g, "curb", W, H);
	const r = dice(23);
	for (let x = 18; x < long - 12; x += 38 + 12 * r()) {
		if (r() < 0.78) {
			tree(g, x, r);
		} else {
			// (A street lamp.)
			g.fillStyle = "#3c4044";
			g.fillRect(x - 0.3, 0, 0.6, 27);
			g.fillRect(x - 0.3, 26.4, 6, 0.5);
			g.fillRect(x + 4, 25.8, 2.4, 0.7);
		}
	}
	for (let x = 11; x < long - 9; x += 19 + 5 * r()) {
		if (r() < 0.72) {
			const paint = pick(
				["#d9dbdc", "#25282b", "#8b9095", "#8f2420", "#2b4a78", "#c9c3b4"],
				r(),
			);
			car(g, x, paint, r() < 0.3);
		}
	}
};

export const paintStreet = (across: number): PicCanvas | undefined => {
	const pic = makeCanvas();
	pic.width = across;
	pic.height = Math.round((across * STREET_ROWS) / 1024);
	const g = pen2d(pic);
	if (!g) {
		return undefined;
	}
	towers(g, pic.width, pic.height);
	houses(g, pic.width, pic.height);
	curb(g, pic.width, pic.height);
	return pic;
};
