// WHAT A PROGRAM HAS IN IT, READ OFF ITS OWN WORDS: its inputs, and its
// blocks of numbers with where each of them goes - for a court on a thread of
// its own, where the card can't be asked in time (see farCard.ts). The blocks
// are all laid out the one way WebGL says itself (std140), so where each
// number goes is worked out here as the card does.

const bare = (src: string) =>
	src.replace(/\/\*[\S\s]*?\*\//g, " ").replace(/\/\/[^\n]*/g, " ");

const words = new Map<string, ReadonlySet<string>>();
// Every word there is in it.
export const wordsIn = (src: string): ReadonlySet<string> => {
	let w = words.get(src);
	if (!w) {
		w = new Set(bare(src).match(/[A-Z_a-z]\w*/g));
		words.set(src, w);
	}
	return w;
};

// A vertex shader's inputs: the place each says it goes in, if it does, and
// how many places it takes (a matrix, one a column).
export const attribsIn = (
	src: string,
): { name: string; at: number | undefined; size: number }[] =>
	[
		...bare(src).matchAll(
			/(?:^|[\n;}])\s*(?:layout\s*\(\s*location\s*=\s*(\d+)\s*\)\s*)?in\s+(?:(?:highp|mediump|lowp)\s+)?(\w+)\s+(\w+)\s*(?:\[\s*(\d+)\s*])?\s*(?=;)/g,
		),
	].map((m) => ({
		name: m[3]!,
		at: m[1] === undefined ? undefined : Number(m[1]),
		size: Number(/^mat(\d)/.exec(m[2]!)?.[1] ?? 1) * Number(m[4] ?? 1),
	}));

// One number (or list of them) in a block: where it starts, from one of a
// list to the next, from a matrix's column to the next (bytes), how many of
// it, and what WebGL calls its kind.
export type InBlock = {
	name: string;
	type: number;
	n: number;
	at: number;
	step: number;
	column: number;
};
export type Block = { name: string; size: number; has: InBlock[] };

// (Each kind: WebGL's number for it, what it starts on a whole one of, how
// long it is, its columns if it is a matrix.)
const KIND: Record<string, readonly [number, number, number, number]> = {
	float: [0x1406, 4, 4, 0],
	int: [0x1404, 4, 4, 0],
	uint: [0x1405, 4, 4, 0],
	bool: [0x8b56, 4, 4, 0],
	vec2: [0x8b50, 8, 8, 0],
	vec3: [0x8b51, 16, 12, 0],
	vec4: [0x8b52, 16, 16, 0],
	ivec2: [0x8b53, 8, 8, 0],
	ivec3: [0x8b54, 16, 12, 0],
	ivec4: [0x8b55, 16, 16, 0],
	uvec2: [0x8dc6, 8, 8, 0],
	uvec3: [0x8dc7, 16, 12, 0],
	uvec4: [0x8dc8, 16, 16, 0],
	mat2: [0x8b5a, 16, 32, 2],
	mat3: [0x8b5b, 16, 48, 3],
	mat4: [0x8b5c, 16, 64, 4],
};
const upTo = (x: number, whole: number) => Math.ceil(x / whole) * whole;

export const blocksIn = (srcs: readonly string[]): Block[] => {
	const blocks = new Map<string, Block>();
	for (const src of srcs) {
		for (const m of bare(src).matchAll(
			/layout\s*\(\s*std140\s*\)\s*uniform\s+(\w+)\s*{([^}]*)}/g,
		)) {
			const name = m[1]!;
			if (blocks.has(name)) {
				continue;
			}
			const has: InBlock[] = [];
			let at = 0;
			for (const d of m[2]!.matchAll(
				/(?:(?:highp|mediump|lowp)\s+)?(\w+)\s+(\w+)\s*(?:\[\s*(\d+)\s*])?\s*;/g,
			)) {
				const kind = KIND[d[1]!];
				if (!kind) {
					// (A thing of the shader's own making: where it goes is never
					// asked - its place is told as the block's.)
					at = Number.NaN;
					continue;
				}
				const [type, whole, long, columns] = kind;
				const list = d[3] !== undefined;
				const n = list ? Number(d[3]) : 1;
				const step = list ? upTo(long, 16) : 0;
				at = upTo(at, list ? 16 : whole);
				has.push({
					name: d[2]!,
					type,
					n,
					at,
					step,
					column: columns > 0 ? 16 : 0,
				});
				at += list ? step * n : long;
			}
			blocks.set(name, { name, size: upTo(at, 16), has });
		}
	}
	return [...blocks.values()];
};
