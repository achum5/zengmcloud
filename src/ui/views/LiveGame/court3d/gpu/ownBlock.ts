// WHAT IS EACH HEAD'S OWN OF WHAT A PROGRAM DRAWS IT BY, IN A BLOCK (as
// the men's is - see men.ts OWN_PAINT): not each of it told the card on its
// own, a dozen and more of them a head, but a block of them each, all of a
// frame's sent in one go (see ownSend), each head drawn pointed at its own
// (see ownBind).
//
// The block is made of the program's own declarations (see ownBlock): each
// source's first of them made it, the rest gone - the same block in each of
// its shaders, as the card has it once.

const DECL = /^uniform\s+(\w+)\s+(\w+)(\[\d+])?;[\t ]*$/gm;

export type OwnBlock = {
	name: string;
	// (Each of its own, in order: whether whole numbers, and whether so
	// many of them - read by its first.)
	own: readonly { name: string; int: boolean; array: boolean }[];
};

// The block of these of the program's uniforms (those of them declared:
// see DECL), and its shaders' sources with it in them.
export const ownBlock = (
	name: string,
	names: readonly string[],
	srcs: readonly string[],
): { block: OwnBlock; srcs: string[] } => {
	const found = new Map<string, RegExpMatchArray>();
	for (const s of srcs) {
		for (const m of s.matchAll(DECL)) {
			if (names.includes(m[2]!) && !found.has(m[2]!)) {
				found.set(m[2]!, m);
			}
		}
	}
	const own = names.flatMap((n) => {
		const m = found.get(n);
		return m
			? [{ name: n, int: /^(u?int|[iu]vec\d)$/.test(m[1]!), array: !!m[3] }]
			: [];
	});
	// (Each as precise as the rest of it, in each shader alike.)
	const glsl = `layout(std140) uniform ${name} {
${own
	.map((o) => {
		const m = found.get(o.name)!;
		return `\thighp ${m[1]} ${m[2]}${m[3] ?? ""};`;
	})
	.join("\n")}
};
`;
	return {
		block: { name, own },
		srcs: srcs.map((s) => {
			let first = true;
			return s.replace(DECL, (all, _type: string, n: string) => {
				if (!names.includes(n)) {
					return all;
				}
				const was = first;
				first = false;
				return was ? glsl : "";
			});
		}),
	};
};

// A program's blocks on the card, a line of them (one a head drawn this
// frame), and the page's copy: where each of its own is in a block (in 4
// bytes; and from one of an array, or a matrix's column, to the next), and
// from one block to the next in the line, as the card lays them out.
export type OwnRows = {
	binding: number;
	buf: WebGLBuffer;
	f: Float32Array;
	i: Int32Array;
	// (And how many of it there are to put: an array's, a matrix's
	// columns.)
	at: Map<string, { at: number; step: number; n: number }>;
	// (Bytes: one block's room in the line.)
	step: number;
	// (How many there is room for, on the page; on the card.)
	room: number;
	sent: number;
};

export const ownRows = (
	gl: WebGL2RenderingContext,
	p: WebGLProgram,
	block: OwnBlock,
	binding: number,
): OwnRows | undefined => {
	const k = gl.getUniformBlockIndex(p, block.name);
	if (k === gl.INVALID_INDEX) {
		return undefined;
	}
	gl.uniformBlockBinding(p, k, binding);
	const size = gl.getActiveUniformBlockParameter(
		p,
		k,
		gl.UNIFORM_BLOCK_DATA_SIZE,
	) as number;
	const names = block.own.map((o) => (o.array ? `${o.name}[0]` : o.name));
	const ix = (gl.getUniformIndices(p, names) ?? []) as number[];
	const found = ix
		.map((i, j) => ({ i, name: block.own[j]!.name }))
		.filter(({ i }) => i !== gl.INVALID_INDEX);
	const list = found.map(({ i }) => i);
	const of = (pname: number) =>
		list.length > 0 ? (gl.getActiveUniforms(p, list, pname) as number[]) : [];
	const offsets = of(gl.UNIFORM_OFFSET);
	const arrays = of(gl.UNIFORM_ARRAY_STRIDE);
	const columns = of(gl.UNIFORM_MATRIX_STRIDE);
	const sizes = of(gl.UNIFORM_SIZE);
	const types = of(gl.UNIFORM_TYPE);
	const cols = (type: number) =>
		type === gl.FLOAT_MAT2
			? 2
			: type === gl.FLOAT_MAT3
				? 3
				: type === gl.FLOAT_MAT4
					? 4
					: 1;
	const at = new Map<string, { at: number; step: number; n: number }>();
	for (const [j, { name }] of found.entries()) {
		at.set(name, {
			at: offsets[j]! / 4,
			step: (arrays[j]! || columns[j]! || 16) / 4,
			n: (sizes[j] ?? 1) * cols(types[j]!),
		});
	}
	const align = Math.max(
		16,
		Number(gl.getParameter(gl.UNIFORM_BUFFER_OFFSET_ALIGNMENT)) || 256,
	);
	const buf = gl.createBuffer();
	const rows: OwnRows = {
		binding,
		buf,
		f: new Float32Array(0),
		i: new Int32Array(0),
		at,
		step: Math.ceil(size / align) * align,
		room: 0,
		sent: 0,
	};
	return rows;
};

// Room for so many on the page (what was in it kept).
const roomFor = (rows: OwnRows, n: number) => {
	if (n <= rows.room) {
		return;
	}
	const room = Math.max(n, rows.room * 2, 16);
	const f = new Float32Array((room * rows.step) / 4);
	f.set(rows.f);
	rows.f = f;
	rows.i = new Int32Array(f.buffer);
	rows.room = room;
};

// Into the `k`th of them, its own `name` (so many numbers to each of an
// array, or each column of a matrix - no more of them than it has, however
// many more are given: a color's alpha not into what is after it). Whole
// numbers as such (see OwnBlock int).
export const ownPut = (
	rows: OwnRows,
	k: number,
	name: string,
	src: ArrayLike<number>,
	w = 4,
	int = false,
) => {
	const o = rows.at.get(name);
	if (!o) {
		return;
	}
	roomFor(rows, k + 1);
	const to = int ? rows.i : rows.f;
	const at = (k * rows.step) / 4 + o.at;
	const n = Math.min(o.n, Math.ceil(src.length / w));
	for (let e = 0; e < n; e++) {
		for (let c = 0; c < w && e * w + c < src.length; c++) {
			to[at + e * o.step + c] = src[e * w + c]!;
		}
	}
};
// (One number.)
export const ownOne = (rows: OwnRows, k: number, name: string, v: number) => {
	const o = rows.at.get(name);
	if (!o) {
		return;
	}
	roomFor(rows, k + 1);
	rows.f[(k * rows.step) / 4 + o.at] = v;
};
export const ownInt = (rows: OwnRows, k: number, name: string, v: number) => {
	const o = rows.at.get(name);
	if (!o) {
		return;
	}
	roomFor(rows, k + 1);
	rows.i[(k * rows.step) / 4 + o.at] = v;
};

// The first `n` of them to the card, in one go.
export const ownSend = (
	gl: WebGL2RenderingContext,
	rows: OwnRows,
	n: number,
) => {
	if (n === 0) {
		return;
	}
	roomFor(rows, n);
	gl.bindBuffer(gl.UNIFORM_BUFFER, rows.buf);
	if (rows.sent < rows.room) {
		gl.bufferData(gl.UNIFORM_BUFFER, rows.room * rows.step, gl.DYNAMIC_DRAW);
		rows.sent = rows.room;
	}
	gl.bufferSubData(gl.UNIFORM_BUFFER, 0, rows.f, 0, (n * rows.step) / 4);
	gl.bindBuffer(gl.UNIFORM_BUFFER, null);
};
// The `k`th of them, for what is drawn next.
export const ownBind = (
	gl: WebGL2RenderingContext,
	rows: OwnRows,
	k: number,
) => {
	gl.bindBufferRange(
		gl.UNIFORM_BUFFER,
		rows.binding,
		rows.buf,
		k * rows.step,
		rows.step,
	);
};
