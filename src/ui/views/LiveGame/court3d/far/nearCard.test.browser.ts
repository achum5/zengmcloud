import { assert, test } from "vitest";
import { makeFarCard } from "./farCard.ts";
import { makeNearCard, wordsOn } from "./nearCard.ts";

// WHAT IS ON THE CANVAS AS THE BROWSER COMES TO TAKE IT, with the frame after it
// already drawn (see WIPED BEFORE THE COPY in nearCard.ts): the frame shown, and
// not an empty canvas.
const SIZE = 16;
const VS = `#version 300 es
in vec2 p; void main() { gl_Position = vec4(p, 0., 1.); }`;
const FS = `#version 300 es
precision highp float; uniform vec4 c; out vec4 o; void main() { o = c; }`;

const taken = () =>
	new Promise((resolve) => {
		requestAnimationFrame(() => {
			setTimeout(resolve, 20);
		});
	});

test.for([
	["the page's", false],
	["a thread's", true],
] as const)(
	"a frame on the canvas stays on it while the next is drawn: %s",
	async ([, off]) => {
		const canvas = document.createElement("canvas");
		canvas.width = SIZE;
		canvas.height = SIZE;
		document.body.append(canvas);
		const near = makeNearCard(
			off ? canvas.transferControlToOffscreen() : canvas,
			true,
			() => {},
		)!;
		const { canvas: farCanvas, card } = makeFarCard(near.here);
		farCanvas.width = SIZE;
		farCanvas.height = SIZE;
		const gl = farCanvas.getContext("webgl2") as WebGL2RenderingContext;
		const program = gl.createProgram();
		for (const [kind, words] of [
			[gl.VERTEX_SHADER, VS],
			[gl.FRAGMENT_SHADER, FS],
		] as const) {
			const s = gl.createShader(kind)!;
			gl.shaderSource(s, words);
			gl.compileShader(s);
			gl.attachShader(program, s);
		}
		gl.bindAttribLocation(program, 0, "p");
		gl.linkProgram(program);
		gl.useProgram(program);
		const c = gl.getUniformLocation(program, "c");
		gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
		gl.bufferData(
			gl.ARRAY_BUFFER,
			new Float32Array([-1, -1, 3, -1, -1, 3]),
			gl.STATIC_DRAW,
		);
		gl.enableVertexAttribArray(0);
		gl.vertexAttribPointer(0, 2, gl.FLOAT, false, 0, 0);
		const tell = (green: number) => {
			gl.viewport(0, 0, SIZE, SIZE);
			gl.clear(gl.COLOR_BUFFER_BIT);
			gl.uniform4f(c, 1, green / 255, 0, 1);
			gl.drawArrays(gl.TRIANGLES, 0, 3);
			const { words, n, big } = card.take();
			near.tell({ words: wordsOn(words), n, big }, false);
		};
		const seen = document.createElement("canvas");
		seen.width = SIZE;
		seen.height = SIZE;
		const on = seen.getContext("2d", { willReadFrequently: true })!;
		tell(20);
		for (let i = 1; i <= 6; i++) {
			near.show();
			tell(20 + i * 20);
			// (A thread's comes to the page's canvas a moment later.)
			if (off) {
				await taken();
			}
			on.drawImage(canvas, 0, 0);
			const [r, g] = on.getImageData(SIZE / 2, SIZE / 2, 1, 1).data;
			assert.closeTo(r!, 255, 2, `frame ${i}`);
			assert.closeTo(g!, i * 20, 2, `frame ${i}`);
			await taken();
		}
		near.drop();
		canvas.remove();
	},
);
