// WHAT THE CARD IS TOLD, WRITTEN DOWN: the court worked out on a thread of
// its own (see courtThread.ts) and the card on the page's - each thing the
// court asks of the card noted there in the order asked (see farCard.ts), a
// frame's worth at a time, and asked of the card itself on the page when that
// frame is due (see nearCard.ts). What both ends go by: a number for each
// function, and what its numbers are.
//
// A letter an argument: `i` a whole number (or on/off), `f` one that need not
// be, `o` something made on the card (its number here, 0 none), `u` a place
// in a program (the same).
export const CALLS = {
	activeTexture: "i",
	attachShader: "oo",
	bindBuffer: "io",
	bindBufferBase: "iio",
	bindBufferRange: "iioii",
	bindFramebuffer: "io",
	bindRenderbuffer: "io",
	bindSampler: "io",
	bindTexture: "io",
	bindVertexArray: "o",
	blendColor: "ffff",
	blendEquationSeparate: "ii",
	blendEquation: "i",
	blendFunc: "ii",
	blendFuncSeparate: "iiii",
	blitFramebuffer: "iiiiiiiiii",
	clear: "i",
	clearBufferfi: "iifi",
	clearColor: "ffff",
	clearDepth: "f",
	clearStencil: "i",
	colorMask: "iiii",
	compileShader: "o",
	copyTexImage2D: "iiiiiiii",
	copyTexSubImage2D: "iiiiiiii",
	copyTexSubImage3D: "iiiiiiiii",
	cullFace: "i",
	deleteBuffer: "o",
	deleteFramebuffer: "o",
	deleteProgram: "o",
	deleteRenderbuffer: "o",
	deleteSampler: "o",
	deleteShader: "o",
	deleteSync: "o",
	deleteTexture: "o",
	deleteVertexArray: "o",
	depthFunc: "i",
	depthMask: "i",
	disable: "i",
	disableVertexAttribArray: "i",
	drawArrays: "iii",
	drawArraysInstanced: "iiii",
	drawElements: "iiii",
	drawElementsInstanced: "iiiii",
	drawRangeElements: "iiiiii",
	enable: "i",
	enableVertexAttribArray: "i",
	flush: "",
	framebufferRenderbuffer: "iiio",
	framebufferTexture2D: "iiioi",
	framebufferTextureLayer: "iioii",
	frontFace: "i",
	generateMipmap: "i",
	lineWidth: "f",
	pixelStorei: "ii",
	polygonOffset: "ff",
	readBuffer: "i",
	renderbufferStorage: "iiii",
	renderbufferStorageMultisample: "iiiii",
	samplerParameterf: "oif",
	samplerParameteri: "oii",
	scissor: "iiii",
	stencilFunc: "iii",
	stencilFuncSeparate: "iiii",
	stencilMask: "i",
	stencilOp: "iii",
	stencilOpSeparate: "iiii",
	texParameterf: "iif",
	texParameteri: "iii",
	texStorage2D: "iiiii",
	texStorage3D: "iiiiii",
	uniform1f: "uf",
	uniform2f: "uff",
	uniform3f: "ufff",
	uniform4f: "uffff",
	uniform1i: "ui",
	uniform2i: "uii",
	uniform3i: "uiii",
	uniform4i: "uiiii",
	uniform1ui: "ui",
	uniform2ui: "uii",
	uniform3ui: "uiii",
	uniform4ui: "uiiii",
	useProgram: "o",
	vertexAttrib1f: "if",
	vertexAttrib2f: "iff",
	vertexAttrib3f: "ifff",
	vertexAttrib4f: "iffff",
	vertexAttribDivisor: "ii",
	vertexAttribIPointer: "iiiii",
	vertexAttribPointer: "iiiiii",
	viewport: "iiii",
} as const;
export type Call = keyof typeof CALLS;
export const CALL_NAMES = Object.keys(CALLS) as Call[];

// A list of numbers a program is told (and how many of them to one).
export const LISTS = [
	"uniform1fv",
	"uniform2fv",
	"uniform3fv",
	"uniform4fv",
	"uniform1iv",
	"uniform2iv",
	"uniform3iv",
	"uniform4iv",
	"uniform1uiv",
	"uniform2uiv",
	"uniform3uiv",
	"uniform4uiv",
] as const;
export const MATRICES = [
	"uniformMatrix2fv",
	"uniformMatrix3fv",
	"uniformMatrix4fv",
	"uniformMatrix2x3fv",
	"uniformMatrix3x2fv",
	"uniformMatrix2x4fv",
	"uniformMatrix4x2fv",
	"uniformMatrix3x4fv",
	"uniformMatrix4x3fv",
] as const;
export const CLEARS = [
	"clearBufferfv",
	"clearBufferiv",
	"clearBufferuiv",
] as const;

// What is made on it: each asked for by one function of its own.
export const MAKES = [
	"createBuffer",
	"createFramebuffer",
	"createProgram",
	"createRenderbuffer",
	"createSampler",
	"createTexture",
	"createVertexArray",
] as const;

// THE NUMBERS OF THEM ALL: the plain calls first, then the lists, the
// matrices, the clears, what is made - then these, each with arguments of its
// own (see farCard.ts, where each is written, and nearCard.ts, where it is
// read).
const from = CALL_NAMES.length;
export const LISTS_FROM = from;
export const MATRICES_FROM = LISTS_FROM + LISTS.length;
export const CLEARS_FROM = MATRICES_FROM + MATRICES.length;
export const MAKES_FROM = CLEARS_FROM + CLEARS.length;
const OWN_FROM = MAKES_FROM + MAKES.length;
export const OWN = {
	createShader: OWN_FROM,
	shaderSource: OWN_FROM + 1,
	bindAttribLocation: OWN_FROM + 2,
	linkProgram: OWN_FROM + 3,
	getUniformLocation: OWN_FROM + 4,
	uniformBlockBinding: OWN_FROM + 5,
	bufferSize: OWN_FROM + 6,
	bufferData: OWN_FROM + 7,
	bufferSubData: OWN_FROM + 8,
	texImage2D: OWN_FROM + 9,
	texSubImage2D: OWN_FROM + 10,
	texImage3D: OWN_FROM + 11,
	texSubImage3D: OWN_FROM + 12,
	drawBuffers: OWN_FROM + 13,
	invalidateFramebuffer: OWN_FROM + 14,
	multiDraw: OWN_FROM + 15,
	readBack: OWN_FROM + 16,
	size: OWN_FROM + 17,
	timed: OWN_FROM + 18,
} as const;

// The kinds of numbers a list sent it can be of (its place here told, with
// how many there are - then the numbers themselves).
export const KINDS = [
	Float32Array,
	Int32Array,
	Uint32Array,
	Uint16Array,
	Int16Array,
	Uint8Array,
	Int8Array,
	Uint8ClampedArray,
] as const;
export type Numbers = InstanceType<(typeof KINDS)[number]>;
export const kindOf = (v: ArrayBufferView): number => {
	for (let k = 0; k < KINDS.length; k++) {
		if (v instanceof KINDS[k]!) {
			return k;
		}
	}
	return -1;
};
// (A list longer than this, bytes: beside the rest, on its own - see
// CardFrame `big`.)
export const BIG_BYTES = 256 * 1024;
// (And one sent every frame - see follow.ts: this, less two for each place
// there is for one; one less again, only how far it has moved on.)
export const FOLLOWED = -3;

// A FRAME'S WORTH of what the card is told: the numbers, `n` of them, and
// whatever is no number beside them (a shader's words, a name, a picture, a
// long list), told by its place there. (The numbers in a list with room after
// them, that the next frame's go in again: read, or sent, before that.)
export type CardTold = {
	words: ArrayBuffer;
	n: number;
	big: unknown[];
};
// And when it is to be seen (the page's clock, ms), how long it is up as a rule
// (paused, twice as long), and whether the court would know how often the
// screen asks for a frame, whatever is drawn (see screenBeat.ts).
export type CardFrame = CardTold & { at: number; gap: number; asks: boolean };

// WHAT THE SCREEN SAYS BACK of each frame seen: when (the page's clock), which
// (its `at` - those before it not told of never were), how long the page was on
// it (ms), and whether it came too late for its turn; how often the screen asks
// for a frame - and when that was last looked at, if it isn't being now.
export type ScreenSays = {
	at: number;
	seen: number;
	work: number;
	late: boolean;
	beat: number;
	asked: number | undefined;
};

// THE CARD AS THE PAGE HAS IT, told the court as it is made: its own
// numbers, the names of all of WebGL's, what else it can do, and what was
// asked of it that nobody can know but by asking (see nearCard.ts cardHere).
export type CardHere = {
	is: Record<string, number>;
	can: string[];
	knows: Record<number, number>;
	// (gl_DrawID: see manyDraws.ts.)
	drawIds: boolean;
};

// What the page has to say back of the card.
export type CardSays = {
	// Programs made (their numbers), or not (and why).
	made?: number[];
	failed?: { id: number; why: string };
	// What was read off it, asked for by the sync of this number.
	read?: { id: number; data: Uint8Array<ArrayBuffer> };
	// How long it took over a frame timed (ms).
	timed?: number;
	// The card lost.
	lost?: true;
};

// The card's own way of being asked for (the same whichever end asks).
export const cardHow = (forced: boolean) => ({
	alpha: false,
	antialias: true,
	depth: true,
	stencil: true,
	premultipliedAlpha: false,
	preserveDrawingBuffer: false,
	failIfMajorPerformanceCaveat: !forced,
});

// A picture dipped this far: as good as black - what goes by of it, not seen.
export const AS_BLACK = 0.98;
