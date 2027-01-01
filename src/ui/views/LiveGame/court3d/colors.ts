// A COLOR, as the pictures and the pages work one out.

// A color's red, green and blue (0 - 255).
export const rgbOf = (c: string): [number, number, number] => {
	const m = /^#?([\da-f]{6})$/i.exec(c.trim());
	if (m) {
		const n = Number.parseInt(m[1]!, 16);
		return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
	}
	const r = /rgba?\(\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)/i.exec(c);
	if (r) {
		return [Number(r[1]), Number(r[2]), Number(r[3])];
	}
	return [128, 128, 128];
};

// How light a color is, 0 (black) to 1 (white).
export const lightness = (c: string): number => {
	const [r, g, b] = rgbOf(c);
	return (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255;
};

// A color a little darker (f < 0) or lighter (f > 0).
const shades = new Map<string, string>();
export const shade = (c: string, f: number): string => {
	const key = `${c}|${f}`;
	let out = shades.get(key);
	if (out === undefined) {
		const [r, g, b] = rgbOf(c);
		const t = f < 0 ? 0 : 255;
		const k = Math.abs(f);
		const mix = (v: number) => Math.round(v + (t - v) * k);
		out = `rgb(${mix(r)}, ${mix(g)}, ${mix(b)})`;
		shades.set(key, out);
	}
	return out;
};
