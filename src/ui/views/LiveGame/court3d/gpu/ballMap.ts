// THE GAME BALL AS BUILT IN BLENDER (see tools/court3d-ball/ball.py),
// onto the graphics card: a cube round it, each of its six faces BALL_MAP_N
// texels square, read in the direction of a point on the ball (its own
// frame - see gameBall.ts) - which way the surface faces there where the
// channels bend it, less the ball's own round (r, g, b: 0.5 none), and how
// much of the leather shows there and how light it is (a: 0.8 a panel's
// own; 0 the rubber). See sculptGl.ts BALL_GLSL for how it is drawn.
//
// The file: "BALL", its version, 0, the face's size (2 bytes); then the
// six faces' rows (+x, -x, +y, -y, +z, -z; each face's first row its t =
// 0), each filtered as a PNG's are, all deflated.

export const BALL_MAP_N = 256;
// (Bump it when ball.py's export is run again: the browser keeps the old
// file otherwise.)
const BALL_MAP_V = 1;

// The six faces' texels, or null if the file couldn't be had.
let faces: Uint8Array | null | undefined;
let loading: Promise<void> | undefined;

const inflate = async (buf: ArrayBuffer): Promise<Uint8Array> =>
	new Uint8Array(
		await new Response(
			new Blob([buf]).stream().pipeThrough(new DecompressionStream("deflate")),
		).arrayBuffer(),
	);

// Rows filtered as a PNG's are (a filter byte, then the row) back to what
// they were.
export const unfilter = (
	raw: Uint8Array,
	rows: number,
	rowBytes: number,
	px = 4,
): Uint8Array => {
	const out = new Uint8Array(rows * rowBytes);
	unfilterRows(raw, out, 0, rows, rowBytes, px);
	return out;
};
// (Rows y0 to y1 of them, those before already done.)
const unfilterRows = (
	raw: Uint8Array,
	out: Uint8Array,
	y0: number,
	y1: number,
	rowBytes: number,
	px: number,
) => {
	for (let y = y0; y < y1; y++) {
		const kind = raw[y * (rowBytes + 1)]!;
		const from = y * (rowBytes + 1) + 1;
		const at = y * rowBytes;
		for (let i = 0; i < rowBytes; i++) {
			const x = raw[from + i]!;
			const a = i >= px ? out[at + i - px]! : 0;
			const b = y > 0 ? out[at - rowBytes + i]! : 0;
			const c = y > 0 && i >= px ? out[at - rowBytes + i - px]! : 0;
			let pred = 0;
			if (kind === 1) {
				pred = a;
			} else if (kind === 2) {
				pred = b;
			} else if (kind === 3) {
				pred = (a + b) >> 1;
			} else if (kind === 4) {
				const p = a + b - c;
				const pa = Math.abs(p - a);
				const pb = Math.abs(p - b);
				const pc = Math.abs(p - c);
				pred = pa <= pb && pa <= pc ? a : pb <= pc ? b : c;
			}
			out[at + i] = (x + pred) & 0xff;
		}
	}
};
// (So many rows a task, the page's frames drawn between: all of them at
// once, most of a frame on a phone - under the lead-in's open, its balls
// moving.)
const UNFILTER_ROWS = 128;

export const parseBallMap = async (buf: ArrayBuffer): Promise<Uint8Array> => {
	const head = new DataView(buf, 0, 8);
	const magic = String.fromCharCode(
		head.getUint8(0),
		head.getUint8(1),
		head.getUint8(2),
		head.getUint8(3),
	);
	const n = head.getUint16(6, true);
	if (magic !== "BALL" || head.getUint8(4) !== 1 || n !== BALL_MAP_N) {
		throw new Error("ball map: not one");
	}
	const raw = await inflate(buf.slice(8));
	const rows = 6 * n;
	const out = new Uint8Array(rows * n * 4);
	for (let y = 0; y < rows; y += UNFILTER_ROWS) {
		if (y > 0) {
			await new Promise((resolve) => setTimeout(resolve, 0));
		}
		unfilterRows(raw, out, y, Math.min(rows, y + UNFILTER_ROWS), n * 4, 4);
	}
	return out;
};

const load = () => {
	if (loading || typeof fetch === "undefined") {
		return;
	}
	if (typeof DecompressionStream === "undefined") {
		faces = null;
		return;
	}
	loading = (async () => {
		try {
			const r = await fetch(`/img/ball/ball.bin?v=${BALL_MAP_V}`);
			if (!r.ok) {
				throw new Error(`ball map: ${r.status}`);
			}
			faces = await parseBallMap(await r.arrayBuffer());
		} catch {
			faces = null;
		}
	})();
};

// THE MAP ON A CARD: made the first time asked for (its room only, the
// file fetched), then a face sent over each frame it is asked for again
// (a phone stalls a frame for a big upload - see props.ts), its smaller
// sizes made once all six are in. `ready`: all of it there to be read.
type OnCard = { tex: WebGLTexture; sent: number; ready: boolean };
const cards = new WeakMap<WebGL2RenderingContext, OnCard>();

const LEVELS = Math.log2(BALL_MAP_N) + 1;

export const ballMapOn = (gl: WebGL2RenderingContext): OnCard => {
	let m = cards.get(gl);
	if (!m) {
		const tex = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_CUBE_MAP, tex);
		gl.texStorage2D(
			gl.TEXTURE_CUBE_MAP,
			LEVELS,
			gl.RGBA8,
			BALL_MAP_N,
			BALL_MAP_N,
		);
		gl.texParameteri(
			gl.TEXTURE_CUBE_MAP,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_CUBE_MAP, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
		gl.texParameteri(gl.TEXTURE_CUBE_MAP, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_CUBE_MAP, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		m = { tex, sent: 0, ready: false };
		cards.set(gl, m);
	}
	if (!m.ready) {
		load();
	}
	if (!m.ready && faces) {
		const size = BALL_MAP_N * BALL_MAP_N * 4;
		gl.bindTexture(gl.TEXTURE_CUBE_MAP, m.tex);
		if (m.sent < 6) {
			// (Sent as it is, whatever the card was last told to do with a
			// picture on the way - and told it again after.)
			const flip = gl.getParameter(gl.UNPACK_FLIP_Y_WEBGL) as boolean;
			const pre = gl.getParameter(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL) as boolean;
			gl.pixelStorei(gl.UNPACK_FLIP_Y_WEBGL, false);
			gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, false);
			gl.texSubImage2D(
				gl.TEXTURE_CUBE_MAP_POSITIVE_X + m.sent,
				0,
				0,
				0,
				BALL_MAP_N,
				BALL_MAP_N,
				gl.RGBA,
				gl.UNSIGNED_BYTE,
				faces.subarray(m.sent * size, (m.sent + 1) * size),
			);
			gl.pixelStorei(gl.UNPACK_FLIP_Y_WEBGL, flip);
			gl.pixelStorei(gl.UNPACK_PREMULTIPLY_ALPHA_WEBGL, pre);
			m.sent += 1;
		} else {
			gl.generateMipmap(gl.TEXTURE_CUBE_MAP);
			m.ready = true;
			// (On the card, and let go of here: a megabyte and a half, on the
			// page and on the court's thread each. A card made later has the
			// file again, out of the browser's own cache.)
			faces = undefined;
			loading = undefined;
		}
	}
	return m;
};
