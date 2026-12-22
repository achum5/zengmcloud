// A FEW OF THE SAME BUFFER TAKEN IN TURN: what is sent for a frame goes into
// the next of them, so as not to write over one the card may still be
// drawing the last frame from. Each made the first time its turn comes, and
// made again only when more has to go in it than it has room for.
//
// The turns are the ring's own, not the frame's number: things drawn only in
// some frames would leave gaps among those made.

export class BufRing {
	#made: { buf: WebGLBuffer; bytes: number }[] = [];
	#turn = 0;
	#most: number;
	constructor(most: number) {
		this.#most = most;
	}
	// The next of them, bound to `target`, with room for `bytes`.
	next(gl: WebGL2RenderingContext, target: number, bytes: number): WebGLBuffer {
		const turn = this.#turn;
		this.#turn = (turn + 1) % this.#most;
		const had = this.#made[turn];
		if (had && had.bytes >= bytes) {
			gl.bindBuffer(target, had.buf);
			return had.buf;
		}
		if (had) {
			gl.deleteBuffer(had.buf);
		}
		const buf = gl.createBuffer();
		gl.bindBuffer(target, buf);
		gl.bufferData(target, bytes, gl.DYNAMIC_DRAW);
		this.#made[turn] = { buf, bytes };
		return buf;
	}
	// All of them let go of.
	drop(gl: WebGL2RenderingContext) {
		for (const { buf } of this.#made) {
			gl.deleteBuffer(buf);
		}
		this.#made = [];
		this.#turn = 0;
	}
}
