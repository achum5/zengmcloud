import { countOf } from "./glCount.ts";
import { readyToDraw } from "./toldOnce.ts";

// DRAWS ONE AFTER THE OTHER WITH NOTHING TOLD THE CARD BETWEEN THEM, ASKED OF
// IT ALL AT ONCE where it can be (WEBGL_multi_draw: Safari 15, Chrome; not
// Firefox): one message for the twenty-eight kinds of people round the court,
// not one each. Where it can't, one by one, the same picture.

type Fn = (...a: any[]) => void;
type Multi = { multiDrawElementsInstancedWEBGL: Fn } | null;
// (`tried`: once - one Safari had it and took none of what it was given:
// WebKit's bug 238239, 2022. That card asked one by one from then on.)
type Way = { multi: Multi; tried: boolean };
const ways = new WeakMap<WebGL2RenderingContext, Way>();
const wayOf = (gl: WebGL2RenderingContext): Way => {
	let w = ways.get(gl);
	if (!w) {
		w = { multi: gl.getExtension("WEBGL_multi_draw") as Multi, tried: false };
		ways.set(gl, w);
	}
	return w;
};

const MOST = 128;
export class ManyDraws {
	private n = 0;
	// (How many indices, where they start - bytes -, how many of it.)
	private readonly counts = new Int32Array(MOST);
	private readonly from = new Int32Array(MOST);
	private readonly many = new Int32Array(MOST);

	// (False: no room for another - what there is drawn first.)
	add(count: number, from: number, many: number): boolean {
		const { n } = this;
		if (n === MOST) {
			return false;
		}
		this.counts[n] = count;
		this.from[n] = from;
		this.many[n] = many;
		this.n += 1;
		return true;
	}

	// All of them drawn, in the order they came - and none left.
	draw(gl: WebGL2RenderingContext, type: number) {
		const { n, counts, from, many } = this;
		this.n = 0;
		const way = n > 1 ? wayOf(gl) : undefined;
		if (way?.multi) {
			if (!way.tried) {
				gl.getError();
			}
			readyToDraw(gl);
			way.multi.multiDrawElementsInstancedWEBGL(
				gl.TRIANGLES,
				counts,
				0,
				type,
				from,
				0,
				many,
				0,
				n,
			);
			const took = way.tried || gl.getError() === gl.NO_ERROR;
			way.tried = true;
			if (took) {
				const count = countOf(gl);
				if (count) {
					count.calls += 1;
					count.draws += n;
					for (let i = 0; i < n; i++) {
						count.faces += (counts[i]! / 3) * many[i]!;
					}
				}
				return;
			}
			way.multi = null;
		}
		for (let i = 0; i < n; i++) {
			gl.drawElementsInstanced(
				gl.TRIANGLES,
				counts[i]!,
				type,
				from[i]!,
				many[i]!,
			);
		}
	}
}
